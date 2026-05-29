package shardkv

//
// client code to talk to a sharded key/value service.
//
// the client first talks to the shardctrler to find out
// the assignment of shards (keys) to groups, and then
// talks to the group that holds the key's shard.
//

import "6.824/labrpc"
import "crypto/rand"
import "math/big"
import "6.824/shardctrler"
import "time"

// 映射 key 到 shardID
// hash 逻辑比较简单，取 key 首字节转整数后 % NShards
// ! 思考：这种哈希方案和一致性哈希的区别？
func key2shard(key string) int {
	shardID := 0
	if len(key) > 0 {
		shardID = int(key[0])
	}
	shardID %= shardctrler.NShards
	return shardID
}

func nrand() int64 {
	max := big.NewInt(int64(1) << 62)
	bigx, _ := rand.Int(rand.Reader, max)
	return bigx.Int64()
}

// 对 shardserver 发起请求的客户端 clerk
// 作为客户端想要调用 sharded kv 存储服务，其请求链路是这样的
//
// 客户端: 
//		-> 客户端初始化 ctrler clerk 取一份 config 存下来
//  	-> shardkv.Clerk.Get(key)
//		-> 内部 key2shard(key)
//		-> 用当前 config 找到 gid
//		-> 用 config.Groups[gid] 找到目标 group 的 servers
//		-> 挨个直接发 ShardKV.Command
//
// 服务端：
//		-> 目标 server 检查“这个 shard 现在是不是该我管”
//		-> 如果是，就进入本 group 的 Raft 执行
//		-> 如果不是，返回 ErrWrongGroup
// 
// 客户端刷新配置，再重试
type Clerk struct {
	ctrlerClerk        *shardctrler.Clerk // 持有 shardctrler clerk，可以给 ctrler 发请求拿配置
	config    shardctrler.Config // shardctrler 所记录的 config
	makeEnd   func(string) *labrpc.ClientEnd
	leaderIds map[int]int
	clientId  int64
	commandId int64
}

func MakeClerk(ctrlers []*labrpc.ClientEnd, makeEnd func(string) *labrpc.ClientEnd) *Clerk {
	ck := &Clerk{
		ctrlerClerk:        shardctrler.MakeClerk(ctrlers),
		makeEnd:   makeEnd,
		leaderIds: make(map[int]int),
		clientId:  nrand(),
		commandId: 0,
	}
	// 通过 shardctrler.Clerk 取一次 config 然后缓存
	ck.config = ck.ctrlerClerk.Query(-1)
	return ck
}

func (ck *Clerk) Get(key string) string {
	return ck.Command(&CommandRequest{Key: key, Op: OpGet})
}

func (ck *Clerk) Put(key string, value string) {
	ck.Command(&CommandRequest{Key: key, Value: value, Op: OpPut})
}
func (ck *Clerk) Append(key string, value string) {
	ck.Command(&CommandRequest{Key: key, Value: value, Op: OpAppend})
}

func (ck *Clerk) Command(request *CommandRequest) string {
	request.ClientId, request.CommandId = ck.clientId, ck.commandId
	for {
		// key -> shardID -> Config.Shards[shardID] -> gid -> group
		shard := key2shard(request.Key)
		gid := ck.config.Shards[shard]
		// 在这个 group 的多个 server 里找 leader 发 ShardKV.Command
		if servers, ok := ck.config.Groups[gid]; ok {
			if _, ok = ck.leaderIds[gid]; !ok {
				ck.leaderIds[gid] = 0
			}
			oldLeaderId := ck.leaderIds[gid]
			newLeaderId := oldLeaderId
			for {
				var response CommandResponse
				ok := ck.makeEnd(servers[newLeaderId]).Call("ShardKV.Command", request, &response)
				if ok && (response.Err == OK || response.Err == ErrNoKey) {
					ck.commandId++
					return response.Value
				} else if ok && response.Err == ErrWrongGroup {
					break
				} else {
					// 找错了会不断去尝试新的 leader id
					newLeaderId = (newLeaderId + 1) % len(servers)
					if newLeaderId == oldLeaderId {
						break
					}
					continue
				}
			}
		}
		time.Sleep(100 * time.Millisecond)
		// 每次发完请求，client 都更新一次配置
		ck.config = ck.ctrlerClerk.Query(-1)
	}
}
