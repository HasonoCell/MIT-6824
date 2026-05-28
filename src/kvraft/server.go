package kvraft

import (
	"bytes"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"6.824/labgob"
	"6.824/labrpc"
	"6.824/raft"
)

const Debug = false

const (
	ExecuteTimeout = 500 * time.Millisecond
	OpGet          = "Get"
	OpPut          = "Put"
	OpAppend       = "Append"
)

func DPrintf(format string, a ...interface{}) (n int, err error) {
	if Debug {
		log.Printf(format, a...)
	}
	return
}

type Op struct {
	Key       string
	Value     string
	Op        string
	ClientId  int64
	CommandId int64
}

type CommandResponse struct {
	Err   Err
	Value string
}

type OperationContext struct {
	MaxAppliedCommandId int64
	LastResponse        *CommandResponse
}

// 上层状态机接口
type KVStateMachine interface {
	Get(key string) (string, Err)
	Put(key, value string) Err
	Append(key, value string) Err
}

// 这里我们通过一个内存里的 map 来实现接口
type MemoryKV struct {
	KV map[string]string
}

func NewMemoryKV() *MemoryKV {
	return &MemoryKV{KV: make(map[string]string)}
}

func (memoryKV *MemoryKV) Get(key string) (string, Err) {
	if value, ok := memoryKV.KV[key]; ok {
		return value, OK
	}
	return "", ErrNoKey
}

func (memoryKV *MemoryKV) Put(key, value string) Err {
	memoryKV.KV[key] = value
	return OK
}

func (memoryKV *MemoryKV) Append(key, value string) Err {
	memoryKV.KV[key] += value
	return OK
}

// =========================

type KVServer struct {
	mu   sync.Mutex
	me   int
	dead int32

	// raft 实例以及 apply channel
	rf      *raft.Raft
	applyCh chan raft.ApplyMsg

	// snapshot 阈值，如果 kv.rf.GetRaftStateSize() >= kv.maxraftstate
	// 那么就会创建一次 snapshot
	maxraftstate int

	// KVServer 已经应用到状态机的最大 Raft log index
	lastApplied int

	// 上层业务状态机
	stateMachine KVStateMachine

	// 客户端去重表
	// key 是 clientId，value 是这个客户端已经执行过的最大命令号和对应响应
	// 必须由 raft 将每一条日志都复制和同步，但是上层的状态机是否真的应用日志取决于实际情况，
	// 比如说如果网络波动发了多次 append 请求，虽然 raft 必须做到每条日志逐一复制，
	// 但是状态机只能应用一条（去重），从而保证业务逻辑的准确
	lastOperations map[int64]OperationContext

	// RPC handler 等待 applier 执行结果的通知表
	notifyChans map[int]chan *CommandResponse
}

func (kv *KVServer) Get(args *GetArgs, reply *GetReply) {
	response := kv.command(Op{
		Key:       args.Key,
		Op:        OpGet,
		ClientId:  args.ClientId,
		CommandId: args.CommandId,
	})
	reply.Err, reply.Value = response.Err, response.Value
}

func (kv *KVServer) PutAppend(args *PutAppendArgs, reply *PutAppendReply) {
	response := kv.command(Op{
		Key:       args.Key,
		Value:     args.Value,
		Op:        args.Op,
		ClientId:  args.ClientId,
		CommandId: args.CommandId,
	})
	reply.Err = response.Err
}

// 通过 goroutine 处理 clietn 请求
func (kv *KVServer) command(command Op) *CommandResponse {
	defer DPrintf("{Node %v} processes command %v", kv.me, command)

	kv.mu.Lock()
	// 请求去重
	if command.Op != OpGet && kv.isDuplicateRequest(command.ClientId, command.CommandId) {
		response := kv.lastOperations[command.ClientId].LastResponse
		kv.mu.Unlock()
		return response
	}
	kv.mu.Unlock()

	// ! 请求入口
	// 调用 raft，如果当前 server 是 leader，Start() 会把这条命令放进 Raft 日志，并返回它的日志 index
	index, _, isLeader := kv.rf.Start(command)
	if !isLeader {
		return &CommandResponse{Err: ErrWrongLeader}
	}

	kv.mu.Lock()
	// rpc handler 创建 notify channel 并开始阻塞
	ch := kv.getNotifyChan(index)
	kv.mu.Unlock()

	select {
	// 当 raft 提交日志后，applier 协程会将 command index 发给 notify chan 从而唤醒这里的 rpc handler 协程
	case result := <-ch:
		go func() {
			kv.mu.Lock()
			kv.removeOutdatedNotifyChan(index)
			kv.mu.Unlock()
		}()
		return result
	// 超时处理
	case <-time.After(ExecuteTimeout):
		go func() {
			kv.mu.Lock()
			kv.removeOutdatedNotifyChan(index)
			kv.mu.Unlock()
		}()
		return &CommandResponse{Err: ErrTimeout}
	}
}

// applier 协程
func (kv *KVServer) applier() {
	for kv.killed() == false {
		message := <-kv.applyCh
		DPrintf("{Node %v} tries to apply message %v", kv.me, message)

		// 处理 command message
		if message.CommandValid {
			kv.mu.Lock()
			if message.CommandIndex <= kv.lastApplied {
				kv.mu.Unlock()
				continue
			}
			kv.lastApplied = message.CommandIndex

			command := message.Command.(Op)
			var response *CommandResponse
			// 更新命令去重表，只对写请求去重，即只有 Put/Append 需要进入去重表
			// 因为 Put/Append 会改变状态，重复执行会出错；Get 不改变状态
			// 去重逻辑是：这个 client 之前已经执行过 commandId 更大或相等的写命令
			if command.Op != OpGet && kv.isDuplicateRequest(command.ClientId, command.CommandId) {
				// 直接返回缓存的 response
				response = kv.lastOperations[command.ClientId].LastResponse

			} else {
				// 如果不是重复请求，就真正执行状态机；如果是写请求，更新去重表
				response = kv.applyLogToStateMachine(command)
				if command.Op != OpGet {
					kv.lastOperations[command.ClientId] = OperationContext{
						MaxAppliedCommandId: command.CommandId,
						LastResponse:        response,
					}
				}
			}

			// 如果本机是 leader 且日志属于当前 term，往 notify chan 发消息唤醒 rpc handler 协程
			if currentTerm, isLeader := kv.rf.GetState(); isLeader && message.CommandTerm == currentTerm {
				ch := kv.getNotifyChan(message.CommandIndex)
				ch <- response
			}

			// 每应用一条日志后检查是否需要快照一次
			if kv.needSnapshot() {
				kv.takeSnapshot(message.CommandIndex)
			}
			kv.mu.Unlock()
			// 处理 snapshot message
		} else if message.SnapshotValid {
			kv.mu.Lock()
			if kv.rf.CondInstallSnapshot(message.SnapshotTerm, message.SnapshotIndex, message.Snapshot) {
				kv.restoreSnapshot(message.Snapshot)
				kv.lastApplied = message.SnapshotIndex
			}
			kv.mu.Unlock()
		} else {
			panic("unexpected ApplyMsg")
		}
	}
}

func (kv *KVServer) applyLogToStateMachine(command Op) *CommandResponse {
	response := &CommandResponse{}
	switch command.Op {
	case OpGet:
		response.Value, response.Err = kv.stateMachine.Get(command.Key)
	case OpPut:
		response.Err = kv.stateMachine.Put(command.Key, command.Value)
	case OpAppend:
		response.Err = kv.stateMachine.Append(command.Key, command.Value)
	default:
		panic("unexpected command op")
	}
	return response
}

func (kv *KVServer) isDuplicateRequest(clientId, commandId int64) bool {
	context, ok := kv.lastOperations[clientId]
	return ok && commandId <= context.MaxAppliedCommandId
}

func (kv *KVServer) getNotifyChan(index int) chan *CommandResponse {
	if _, ok := kv.notifyChans[index]; !ok {
		kv.notifyChans[index] = make(chan *CommandResponse, 1)
	}
	return kv.notifyChans[index]
}

func (kv *KVServer) removeOutdatedNotifyChan(index int) {
	delete(kv.notifyChans, index)
}

func (kv *KVServer) needSnapshot() bool {
	return kv.maxraftstate != -1 && kv.rf.GetRaftStateSize() >= kv.maxraftstate
}

// 保存 KV 数据表和去重表，防止节点重启或安装 snapshot 后会忘记哪些写命令已经执行过
func (kv *KVServer) takeSnapshot(index int) {
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	if e.Encode(kv.stateMachine.(*MemoryKV).KV) != nil ||
		e.Encode(kv.lastOperations) != nil {
		panic("failed to encode snapshot")
	}

	// 调用 raft 开始保存数据快照和 raft 状态
	kv.rf.Snapshot(index, w.Bytes())
}

// 将快照数据解码到新的状态机，然后替换旧的状态机
func (kv *KVServer) restoreSnapshot(snapshot []byte) {
	if snapshot == nil {
		kv.stateMachine = NewMemoryKV()
		kv.lastOperations = make(map[int64]OperationContext)
		return
	}

	r := bytes.NewBuffer(snapshot)
	d := labgob.NewDecoder(r)
	var stateMachine map[string]string
	var lastOperations map[int64]OperationContext
	if d.Decode(&stateMachine) != nil || d.Decode(&lastOperations) != nil {
		panic("failed to decode snapshot")
	}
	kv.stateMachine = &MemoryKV{KV: stateMachine}
	kv.lastOperations = lastOperations
}

func (kv *KVServer) Kill() {
	atomic.StoreInt32(&kv.dead, 1)
	kv.rf.Kill()
}

func (kv *KVServer) killed() bool {
	return atomic.LoadInt32(&kv.dead) == 1
}

func StartKVServer(servers []*labrpc.ClientEnd, me int, persister *raft.Persister, maxraftstate int) *KVServer {
	labgob.Register(Op{})
	labgob.Register(CommandResponse{})

	kv := &KVServer{
		me:             me,
		maxraftstate:   maxraftstate,
		applyCh:        make(chan raft.ApplyMsg),
		lastApplied:    0,
		stateMachine:   NewMemoryKV(),
		lastOperations: make(map[int64]OperationContext),
		notifyChans:    make(map[int]chan *CommandResponse),
	}

	kv.restoreSnapshot(persister.ReadSnapshot())
	kv.rf = raft.Make(servers, me, persister, kv.applyCh)
	go kv.applier()

	return kv
}
