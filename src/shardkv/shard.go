package shardkv

// shard：一片数据分区，一段 key space，对应“数据”；
// gid/group：负责某些 shard 的一个 Raft 副本组，即所谓的“一个被 shardctrler 控制的 shard kv cluster”；
// node/server：这个 group 里的单个副本节点，对应“一个 shard kv cluster 中的一个节点”；
// 这里的 Shard Struct 即代表某个 shard 在某个 shardkv 节点上的本地状态机分片。
// 相比起我们 lab3 的状态机，除了存储数据的 map，多一个 status 代表这个 shard 的状态

// 一个 shard，其实就是一个从大数据表拆下来的小 map
type ShardData map[string]string

type Shard struct {
	KV     ShardData
	Status ShardStatus
}

func NewShard() *Shard {
	return &Shard{make(map[string]string), Serving}
}

func (shard *Shard) Get(key string) (string, Err) {
	if value, ok := shard.KV[key]; ok {
		return value, OK
	}
	return "", ErrNoKey
}

func (shard *Shard) Put(key, value string) Err {
	shard.KV[key] = value
	return OK
}

func (shard *Shard) Append(key, value string) Err {
	shard.KV[key] += value
	return OK
}

func (shard *Shard) deepCopy() ShardData {
	newShard := make(map[string]string)
	for k, v := range shard.KV {
		newShard[k] = v
	}
	return newShard
}
