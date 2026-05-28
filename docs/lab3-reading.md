# Lab3 KVRaft 代码导读

本文基于 `docs/lab3.md` 的设计思路，结合当前仓库里的 `src/kvraft` 实现，按一条请求从客户端进入、经过 Raft 共识、被状态机应用、再返回客户端的顺序来阅读 Lab3。

Lab3 的目标不是实现一个普通的内存 KV，而是实现一个基于 Raft replicated state machine 的线性一致 KV 服务。核心问题有三个：

- 所有副本必须按同一顺序执行同一批命令。
- 客户端重试不能导致写命令重复执行。
- Raft 日志变大后，要能用 snapshot 压缩状态并在重启后恢复。

对应代码主要在：

- `src/kvraft/common.go`
- `src/kvraft/client.go`
- `src/kvraft/server.go`
- `src/raft/raft.go`

## 1. 总览：Lab3 的主调用链

一次 `Put/Append/Get` 请求的完整链路是：

```text
Clerk.Get / Clerk.PutAppend
  -> KVServer.Get / KVServer.PutAppend
  -> KVServer.command(command)
  -> raft.Start(command)
  -> Raft 日志复制并提交
  -> Raft applier 向 kv.applyCh 发送 ApplyMsg
  -> KVServer.applier()
  -> applyLogToStateMachine(command)
  -> 通过 notifyChans[index] 唤醒等待中的 RPC handler
  -> RPC handler 返回给 Clerk
  -> Clerk commandId++
```

其中有一个非常重要的分工：

```text
RPC handler 只负责把命令交给 Raft，并等待结果。
真正修改 KV 状态机的地方只有 KVServer.applier()。
```

这和 Raft 的 replicated state machine 模型一致：每个节点都从自己的 Raft 层拿到已经提交的日志，然后按日志顺序应用到本地状态机。只要 Raft 保证日志顺序一致，KV 状态机最终也会一致。

## 2. RPC 参数：为什么带 ClientId 和 CommandId

`src/kvraft/common.go` 中的请求参数：

```go
type PutAppendArgs struct {
	Key       string
	Value     string
	Op        string
	ClientId  int64
	CommandId int64
}

type GetArgs struct {
	Key       string
	ClientId  int64
	CommandId int64
}
```

`ClientId` 和 `CommandId` 用来唯一标识一条客户端命令：

```text
(ClientId, CommandId) -> 一条逻辑客户端请求
```

为什么需要它们？

假设客户端发出 `Append("x", "a")`，leader 已经把这条日志提交并应用了，但回复包丢了。客户端不知道请求是否成功，只能重试。如果服务端没有去重，第二次重试又会执行一次 `Append`，结果 `x` 会多一个 `"a"`。

所以 Lab3 必须做到：

```text
同一条写命令可以被提交多次，但只能真正 apply 到状态机一次。
```

当前实现中，服务端用 `lastOperations` 保存每个 client 已执行过的最大 command id 和当时的响应：

```go
type OperationContext struct {
	MaxAppliedCommandId int64
	LastResponse        *CommandResponse
}
```

这个结构的含义是：

```text
clientId -> 这个 client 已经执行到哪个 commandId，以及那条命令的返回值
```

重复请求到来时，服务端不再重新执行，而是直接返回上一次保存的结果。

## 3. 客户端：重试时 CommandId 不能变

客户端结构在 `src/kvraft/client.go`：

```go
type Clerk struct {
	servers   []*labrpc.ClientEnd
	leaderId  int64
	clientId  int64
	commandId int64
}
```

`MakeClerk()` 初始化：

```go
ck.leaderId = 0
ck.clientId = nrand()
ck.commandId = 0
```

`clientId` 用随机数生成。`leaderId` 是客户端记住的“上一次可能是 leader 的 server”，这样下一次请求可以优先打到它，减少盲目轮询。

### Get

`Get()` 的核心逻辑：

```go
args := GetArgs{Key: key, ClientId: ck.clientId, CommandId: ck.commandId}
for {
	var reply GetReply
	ok := ck.servers[ck.leaderId].Call("KVServer.Get", &args, &reply)
	if !ok || reply.Err == ErrWrongLeader || reply.Err == ErrTimeout {
		ck.leaderId = (ck.leaderId + 1) % int64(len(ck.servers))
		continue
	}
	ck.commandId++
	return reply.Value
}
```

注意这两个点：

- `args` 在循环外构造。
- 只有收到明确成功结果后，才执行 `ck.commandId++`。

也就是说，同一次逻辑请求在重试期间使用相同的 `CommandId`。这正是服务端去重的基础。

### PutAppend

`PutAppend()` 也是同样模式：

```go
args := PutAppendArgs{
	Key:       key,
	Value:     value,
	Op:        op,
	ClientId:  ck.clientId,
	CommandId: ck.commandId,
}
for {
	var reply PutAppendReply
	ok := ck.servers[ck.leaderId].Call("KVServer.PutAppend", &args, &reply)
	if !ok || reply.Err == ErrWrongLeader || reply.Err == ErrTimeout {
		ck.leaderId = (ck.leaderId + 1) % int64(len(ck.servers))
		continue
	}
	ck.commandId++
	return
}
```

客户端会一直重试，直到遇到一个能给出成功响应的 leader。

## 4. 服务端结构：状态机、去重表、通知表

`src/kvraft/server.go` 的 `KVServer`：

```go
type KVServer struct {
	mu      sync.Mutex
	me      int
	rf      *raft.Raft
	applyCh chan raft.ApplyMsg
	dead    int32

	maxraftstate int
	lastApplied  int

	stateMachine   KVStateMachine
	lastOperations map[int64]OperationContext
	notifyChans    map[int]chan *CommandResponse
}
```

这些字段可以分为四类：

- `rf/applyCh`：和 Raft 层通信。
- `stateMachine`：真正保存 key/value 数据。
- `lastOperations`：去重表，保证写命令 exactly once。
- `notifyChans`：RPC handler 和 applier 之间的等待/唤醒机制。

`stateMachine` 当前是内存实现：

```go
type MemoryKV struct {
	KV map[string]string
}
```

它只提供三个操作：

```go
Get(key string) (string, Err)
Put(key, value string) Err
Append(key, value string) Err
```

这层抽象的重点不是复杂度，而是把“KV 状态机操作”和“Raft/RPC/去重控制逻辑”分开。

## 5. RPC Handler：把请求交给 Raft

外部 RPC 入口有两个：

```go
func (kv *KVServer) Get(args *GetArgs, reply *GetReply)
func (kv *KVServer) PutAppend(args *PutAppendArgs, reply *PutAppendReply)
```

它们都只是把参数转成统一的 `Op`，然后调用：

```go
response := kv.command(Op{...})
```

`Op` 是真正进入 Raft 日志的命令：

```go
type Op struct {
	Key       string
	Value     string
	Op        string
	ClientId  int64
	CommandId int64
}
```

### command 的第一步：写请求快速去重

`command()` 开头：

```go
kv.mu.Lock()
if command.Op != OpGet && kv.isDuplicateRequest(command.ClientId, command.CommandId) {
	response := kv.lastOperations[command.ClientId].LastResponse
	kv.mu.Unlock()
	return response
}
kv.mu.Unlock()
```

这里是一个优化：如果服务端已经明确知道这条写请求执行过，就不需要再走 Raft，直接返回上一次结果。

只对非 `Get` 请求做这个快速返回，因为：

- `Put/Append` 会改变状态，必须 exactly once。
- `Get` 不改变状态，但为了线性一致性，当前实现仍然让 `Get` 走 Raft。

注意：这里没有判断出来重复，不代表它一定不是重复。可能之前的同一条请求已经进入 Raft 但还没 apply。所以后面在 `applier()` 中还会再做一次去重，那里才是最终防线。

### command 的第二步：调用 raft.Start

```go
index, _, isLeader := kv.rf.Start(command)
if !isLeader {
	return &CommandResponse{Err: ErrWrongLeader}
}
```

`raft.Start(command)` 的含义是：

```text
如果当前节点是 leader，就把 command 追加到本地 Raft 日志，并异步复制给其他节点。
如果当前节点不是 leader，直接返回 isLeader=false。
```

这里拿到的 `index` 是这条命令在 Raft 日志中的 index。后面 `notifyChans` 就靠这个 index 把 applier 的执行结果送回对应的 RPC handler。

### command 的第三步：注册 notify channel 并等待

```go
kv.mu.Lock()
ch := kv.getNotifyChan(index)
kv.mu.Unlock()

select {
case result := <-ch:
	...
	return result
case <-time.After(ExecuteTimeout):
	...
	return &CommandResponse{Err: ErrTimeout}
}
```

`getNotifyChan(index)`：

```go
func (kv *KVServer) getNotifyChan(index int) chan *CommandResponse {
	if _, ok := kv.notifyChans[index]; !ok {
		kv.notifyChans[index] = make(chan *CommandResponse, 1)
	}
	return kv.notifyChans[index]
}
```

这个 channel 的角色是：

```text
RPC handler: 我把命令交给 Raft 了，现在等 index 对应的日志 apply 完。
applier: index 这条日志已经 apply 完了，我把结果发给等待者。
```

为什么 channel 是 buffered，容量为 1？

```go
make(chan *CommandResponse, 1)
```

因为 applier 发送结果时不应该因为 RPC handler 已经超时离开而永久阻塞。容量为 1 可以容纳一次通知。

### command 的第四步：超时后让客户端重试

```go
case <-time.After(ExecuteTimeout):
	return &CommandResponse{Err: ErrTimeout}
```

超时不代表命令失败。它只表示当前 server 在规定时间内没有办法确认结果。客户端收到 `ErrTimeout` 后会换 server 或继续重试。

这个设计依赖 `(ClientId, CommandId)`：即使第一次请求后来真的被提交了，客户端重试也不会导致写命令重复应用。

## 6. applier：唯一修改状态机的地方

`StartKVServer()` 中启动 applier：

```go
kv.rf = raft.Make(servers, me, persister, kv.applyCh)
go kv.applier()
```

Raft 层提交日志后，会向 `kv.applyCh` 发送 `ApplyMsg`。KV 层的 `applier()` 长期读取这个 channel：

```go
func (kv *KVServer) applier() {
	for kv.killed() == false {
		message := <-kv.applyCh
		...
	}
}
```

### 防止状态机回退

处理普通日志前：

```go
if message.CommandIndex <= kv.lastApplied {
	kv.mu.Unlock()
	continue
}
kv.lastApplied = message.CommandIndex
```

这个判断用于丢弃过期日志。

为什么会有过期日志？因为 snapshot 和普通日志都可能从 Raft 层进入 `applyCh`。如果 KV 层已经安装了一个包含更高 index 的 snapshot，之后又收到旧 index 的日志，就不能再应用，否则状态机会回退。

### 应用前再做一次去重

```go
command := message.Command.(Op)
var response *CommandResponse
if command.Op != OpGet && kv.isDuplicateRequest(command.ClientId, command.CommandId) {
	response = kv.lastOperations[command.ClientId].LastResponse
} else {
	response = kv.applyLogToStateMachine(command)
	if command.Op != OpGet {
		kv.lastOperations[command.ClientId] = OperationContext{
			MaxAppliedCommandId: command.CommandId,
			LastResponse:        response,
		}
	}
}
```

这是 exactly once 的关键逻辑。

对 `Put/Append`：

- 如果重复，直接取历史 response，不再执行状态机操作。
- 如果不重复，执行状态机，并记录这个 client 的最新 command id 和 response。

对 `Get`：

- 不写入 `lastOperations`。
- 每次都从状态机读取。

当前实现让 `Get` 也进入 Raft 日志，所以当 `Get` 被 apply 时，它前面的所有已提交写日志都已经按序 apply 了，因此读到的是线性一致视角下的结果。

### 真正修改 KV 的函数

```go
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
```

这是整个 KVServer 中唯一应该执行 `Put/Append` 的地方。

这个约束非常重要：

```text
不要在 RPC handler 中直接改 stateMachine。
不要在收到客户端请求时直接返回本地读结果。
状态机只能被已提交、按序 apply 的 Raft 日志驱动。
```

## 7. notify：为什么只通知当前 term 的 leader

applier 执行完状态机后，会尝试通知等待中的 RPC handler：

```go
if currentTerm, isLeader := kv.rf.GetState(); isLeader && message.CommandTerm == currentTerm {
	ch := kv.getNotifyChan(message.CommandIndex)
	ch <- response
}
```

这里有两个判断：

```text
当前节点仍然是 leader
并且这条日志属于当前 term
```

为什么不能随便按 index 通知？

因为 `notifyChans` 的 key 只有日志 index：

```go
map[int]chan *CommandResponse
```

如果一个节点曾经是 leader，在 index=10 上接收了客户端请求，然后它失去 leader 身份。后来它又重新成为 leader，而旧的 RPC handler 还没超时。如果此时 index=10 的某条日志被 apply，直接按 index 通知旧 channel，可能会把不属于那条客户端请求的结果返回给客户端。

所以这里要求：

```text
只有当前 leader，且 apply 的日志 term 还是当前 term，才允许通知等待者。
```

旧 leader 上还在等的 RPC handler 会超时，客户端会重试。重试依靠 `(ClientId, CommandId)` 保证不会重复执行写命令。

## 8. 去重：两层检查分别解决什么

当前实现有两处去重。

第一处在 `command()` 进入 Raft 前：

```go
if command.Op != OpGet && kv.isDuplicateRequest(...) {
	return lastResponse
}
```

这是性能优化。它避免已经执行过的写请求再次进入 Raft。

第二处在 `applier()` 应用日志前：

```go
if command.Op != OpGet && kv.isDuplicateRequest(...) {
	response = lastResponse
} else {
	response = kv.applyLogToStateMachine(command)
	kv.lastOperations[...] = ...
}
```

这是正确性保证。即使重复请求已经进入 Raft 日志，也不能让它重复修改状态机。

真正必须正确的是第二处。

举例：

```text
1. Client 发送 Append(x, "a"), commandId=7。
2. Leader 复制并提交，applier 执行，x = x + "a"。
3. 回复丢失。
4. Client 用同一个 commandId=7 重试。
5. 重试请求可能又进入 Raft 日志。
6. applier 看到 clientId 的 MaxAppliedCommandId >= 7，直接返回旧 response。
7. x 不会再次 append "a"。
```

这就是 Lab3 中 exactly once 的实际落点。

## 9. Snapshot：压缩的不只是 KV 数据

当 Raft 持久化状态超过 `maxraftstate` 时，KV 层会创建 snapshot：

```go
func (kv *KVServer) needSnapshot() bool {
	return kv.maxraftstate != -1 && kv.rf.GetRaftStateSize() >= kv.maxraftstate
}
```

在 `applier()` 中，每应用一条日志后检查：

```go
if kv.needSnapshot() {
	kv.takeSnapshot(message.CommandIndex)
}
```

`takeSnapshot()` 编码两个对象：

```go
if e.Encode(kv.stateMachine.(*MemoryKV).KV) != nil ||
	e.Encode(kv.lastOperations) != nil {
	panic("failed to encode snapshot")
}
kv.rf.Snapshot(index, w.Bytes())
```

这里必须同时保存：

- `stateMachine`：KV 数据本身。
- `lastOperations`：去重表。

为什么 snapshot 必须包含去重表？

因为如果只保存 KV 数据，不保存 `lastOperations`，节点重启或安装 snapshot 后会忘记哪些写命令已经执行过。之后客户端重试旧命令时，服务端可能再次执行写操作，破坏 exactly once。

### restoreSnapshot

启动时：

```go
kv.restoreSnapshot(persister.ReadSnapshot())
kv.rf = raft.Make(servers, me, persister, kv.applyCh)
```

安装 snapshot 时：

```go
if kv.rf.CondInstallSnapshot(message.SnapshotTerm, message.SnapshotIndex, message.Snapshot) {
	kv.restoreSnapshot(message.Snapshot)
	kv.lastApplied = message.SnapshotIndex
}
```

`restoreSnapshot()` 解码：

```go
var stateMachine map[string]string
var lastOperations map[int64]OperationContext
if d.Decode(&stateMachine) != nil || d.Decode(&lastOperations) != nil {
	panic("failed to decode snapshot")
}
kv.stateMachine = &MemoryKV{KV: stateMachine}
kv.lastOperations = lastOperations
```

恢复后，KV 数据和去重表会回到同一个 apply index 对应的状态。

## 10. 三节点一次 Put 的完整链路

假设有三个 KVServer：

```text
S0, S1, S2
```

其中 `S0` 的 Raft 是 leader。客户端执行：

```go
ck.Put("x", "1")
```

### 第一步：客户端构造请求

客户端当前状态：

```text
clientId = 100
commandId = 3
leaderId = 0
```

构造：

```text
PutAppendArgs{
  Key: "x",
  Value: "1",
  Op: "Put",
  ClientId: 100,
  CommandId: 3,
}
```

然后调用：

```text
S0.KVServer.PutAppend(args, reply)
```

### 第二步：S0 进入 command

`PutAppend()` 转成：

```text
Op{
  Key: "x",
  Value: "1",
  Op: "Put",
  ClientId: 100,
  CommandId: 3,
}
```

`command()` 先查去重表：

```text
lastOperations[100] 不存在
```

所以不能直接返回，继续走 Raft：

```go
index, _, isLeader := kv.rf.Start(command)
```

假设 Raft 返回：

```text
index = 8
isLeader = true
```

S0 注册等待 channel：

```text
notifyChans[8] = make(chan *CommandResponse, 1)
```

RPC handler 阻塞等待：

```text
<-notifyChans[8]
```

### 第三步：Raft 复制日志

S0 的 Raft 把这条 `Op` 作为日志 index=8 追加到本地，然后通过日志复制发送给 S1/S2。

当多数派，例如 S0 和 S1，都复制了 index=8 后，S0 的 Raft 推进：

```text
commitIndex = 8
```

随后 S0 的 Raft applier 发送：

```text
ApplyMsg{
  CommandValid: true,
  Command: Op{Put x=1, ClientId=100, CommandId=3},
  CommandIndex: 8,
  CommandTerm: currentTerm,
}
```

这个消息进入 S0 的 `kv.applyCh`。

### 第四步：S0 的 KV applier 应用日志

`KVServer.applier()` 收到 index=8：

```text
message.CommandIndex = 8
kv.lastApplied = 7
```

因为 `8 > 7`，可以应用：

```text
kv.lastApplied = 8
```

再查去重表：

```text
lastOperations[100] 不存在
```

执行：

```go
kv.stateMachine.Put("x", "1")
```

状态机变成：

```text
x = "1"
```

记录去重信息：

```text
lastOperations[100] = {
  MaxAppliedCommandId: 3,
  LastResponse: OK,
}
```

### 第五步：S0 通知等待的 RPC handler

applier 判断：

```text
S0 当前仍然是 leader
message.CommandTerm == currentTerm
```

成立，于是：

```go
ch := kv.getNotifyChan(8)
ch <- response
```

RPC handler 从 `notifyChans[8]` 收到：

```text
CommandResponse{Err: OK}
```

返回给客户端。

客户端收到成功后：

```text
commandId: 3 -> 4
```

### 第六步：follower 也应用同一条日志

S1/S2 的 Raft 之后也会把 index=8 apply 到各自的 `kv.applyCh`。

它们执行同样的状态机操作：

```text
x = "1"
lastOperations[100].MaxAppliedCommandId = 3
```

但 follower 不会通知客户端：

```go
if currentTerm, isLeader := kv.rf.GetState(); isLeader && message.CommandTerm == currentTerm {
	...
}
```

因为 follower 上 `isLeader == false`。

最终三个副本状态一致：

```text
S0: x="1", lastOperations[100]=3
S1: x="1", lastOperations[100]=3
S2: x="1", lastOperations[100]=3
```

## 11. 读代码时要抓住的几个不变量

### 不变量一：状态机只由 applier 修改

`Put/Append` 不应该在 RPC handler 中直接执行。RPC handler 只负责 `raft.Start()` 和等待结果。

### 不变量二：写命令必须 exactly once

`Put/Append` 必须使用 `(ClientId, CommandId)` 去重。真正保证正确性的去重点在 `applier()` 中。

### 不变量三：Get 也通过 Raft

当前实现没有使用 ReadIndex 或 lease read。为了简单保证线性一致性，`Get` 也作为一条 Raft 日志提交和 apply。

### 不变量四：notify 不是提交依据

`notifyChans` 只是把 apply 结果送回正在等待的 RPC handler。日志是否提交由 Raft 决定，状态机是否执行由 `applyCh` 驱动。

### 不变量五：snapshot 必须包含去重表

snapshot 只保存 KV 数据是不够的。`lastOperations` 是线性一致性的一部分，也必须和状态机一起持久化。

## 12. 推荐阅读顺序

建议按这个顺序读代码：

1. `src/kvraft/common.go`
   理解 RPC 参数、错误码，以及为什么请求里带 `ClientId/CommandId`。

2. `src/kvraft/client.go`
   看客户端如何缓存 leader、如何重试、为什么重试期间不递增 `commandId`。

3. `src/kvraft/server.go` 的 `KVServer` 结构体
   先理解 `stateMachine`、`lastOperations`、`notifyChans` 三个字段。

4. `src/kvraft/server.go` 的 `command()`
   重点看 `raft.Start()`、`getNotifyChan(index)`、超时返回。

5. `src/kvraft/server.go` 的 `applier()`
   这是 Lab3 最关键函数。看 apply 顺序、去重、notify、snapshot。

6. `src/kvraft/server.go` 的 `takeSnapshot()` 和 `restoreSnapshot()`
   确认 snapshot 里同时保存了 KV 数据和去重表。

如果这条链路读通了，Lab3 的主体就清楚了：

```text
客户端请求不是直接改 KV。
请求先变成 Raft 日志。
Raft 提交后，applier 顺序驱动状态机。
写请求靠去重表保证 exactly once。
结果靠 notifyChans 回到原 RPC handler。
snapshot 同时保存状态机和去重表。
```
