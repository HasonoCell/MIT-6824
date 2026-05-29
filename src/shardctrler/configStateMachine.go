package shardctrler

import (
	"sort"
)

// lab4 中 shard ctrler 的实现和 lab3 逻辑基本一致。
// 区别在于上层状态机的差别，lab3 的状态机本质是一个 map 数据表，接受 get/put/append 操作；
// lab4 的状态机充当配置中心，本质是一个 config 数组，每个 config 存储一个 shard kv cluster 的信息，接受 join/leave/move/query 操作。
type ConfigStateMachine interface {
	Join(groups map[int][]string) Err
	Leave(gids []int) Err
	Move(shard, gid int) Err
	Query(num int) (Config, Err)
}

type MemoryConfigStateMachine struct {
	Configs []Config // config 数组，存储多个版本的 config
}

func NewMemoryConfigStateMachine() *MemoryConfigStateMachine {
	// 初始只创建包含一个 config 的状态机
	cf := &MemoryConfigStateMachine{make([]Config, 1)}
	cf.Configs[0] = DefaultConfig()
	return cf
}

// 新加入 groups(gid -> servers[])
func (cf *MemoryConfigStateMachine) Join(groups map[int][]string) Err {
	lastConfig := cf.Configs[len(cf.Configs)-1]
	newConfig := Config{len(cf.Configs), lastConfig.Shards, deepCopy(lastConfig.Groups)}
	for gid, servers := range groups {
		// 加入新 config 的 groups
		if _, ok := newConfig.Groups[gid]; !ok {
			newServers := make([]string, len(servers))
			copy(newServers, servers)
			newConfig.Groups[gid] = newServers
		}
	}

	// 获取 gid 到 shardIDs 的映射
	g2s := Group2Shards(newConfig)
	// rebalance 循环
	// 每次找 shard 最多的 group 和 shard 最少的 group
	// 从最多的那里拿一个 shard 给最少的，一直做到尽量均匀为止
	for {
		source, target := GetGIDWithMaximumShards(g2s), GetGIDWithMinimumShards(g2s)
		if source != 0 && len(g2s[source])-len(g2s[target]) <= 1 {
			break
		}
		g2s[target] = append(g2s[target], g2s[source][0])
		g2s[source] = g2s[source][1:]
	}

	// 再转回 shard -> gid
	var newShards [NShards]int
	for gid, shardIDs := range g2s {
		for _, shardID := range shardIDs {
			newShards[shardID] = gid
		}
	}
	newConfig.Shards = newShards
	cf.Configs = append(cf.Configs, newConfig)
	return OK
}

func (cf *MemoryConfigStateMachine) Leave(gids []int) Err {
	lastConfig := cf.Configs[len(cf.Configs)-1]
	newConfig := Config{len(cf.Configs), lastConfig.Shards, deepCopy(lastConfig.Groups)}
	s2g := Group2Shards(newConfig)
	orphanShards := make([]int, 0)
	for _, gid := range gids {
		delete(newConfig.Groups, gid)
		if shards, ok := s2g[gid]; ok {
			orphanShards = append(orphanShards, shards...)
			delete(s2g, gid)
		}
	}
	var newShards [NShards]int
	// load balancing is performed only when raft groups exist
	if len(newConfig.Groups) != 0 {
		for _, shard := range orphanShards {
			target := GetGIDWithMinimumShards(s2g)
			s2g[target] = append(s2g[target], shard)
		}
		for gid, shards := range s2g {
			for _, shard := range shards {
				newShards[shard] = gid
			}
		}
	}
	newConfig.Shards = newShards
	cf.Configs = append(cf.Configs, newConfig)
	return OK
}

func (cf *MemoryConfigStateMachine) Move(shard, gid int) Err {
	lastConfig := cf.Configs[len(cf.Configs)-1]
	newConfig := Config{len(cf.Configs), lastConfig.Shards, deepCopy(lastConfig.Groups)}
	newConfig.Shards[shard] = gid
	cf.Configs = append(cf.Configs, newConfig)
	return OK
}

// 查最新一次 config
func (cf *MemoryConfigStateMachine) Query(num int) (Config, Err) {
	if num < 0 || num >= len(cf.Configs) {
		return cf.Configs[len(cf.Configs)-1], OK
	}
	return cf.Configs[num], OK
}

// 返回每个 gid 代表的 group 存储的 shards
func Group2Shards(config Config) map[int][]int {
	g2s := make(map[int][]int)
	for gid := range config.Groups {
		g2s[gid] = make([]int, 0)
	}
	for shardID, gid := range config.Shards {
		g2s[gid] = append(g2s[gid], shardID)
	}
	return g2s
}

// 返回存储最多的 shards 对应的 gid
func GetGIDWithMinimumShards(g2s map[int][]int) int {
	// make iteration deterministic
	var keys []int
	for k := range g2s {
		keys = append(keys, k)
	}
	sort.Ints(keys)
	// find GID with minimum shards
	index, min := -1, NShards+1
	for _, gid := range keys {
		if gid != 0 && len(g2s[gid]) < min {
			index, min = gid, len(g2s[gid])
		}
	}
	return index
}

// 返回存储最少的 shards 对应的 gid
func GetGIDWithMaximumShards(g2s map[int][]int) int {
	// always choose gid 0 if there is any
	if shards, ok := g2s[0]; ok && len(shards) > 0 {
		return 0
	}
	// make iteration deterministic
	var keys []int
	for k := range g2s {
		keys = append(keys, k)
	}
	sort.Ints(keys)
	// find GID with maximum shards
	index, max := -1, -1
	for _, gid := range keys {
		if len(g2s[gid]) > max {
			index, max = gid, len(g2s[gid])
		}
	}
	return index
}

func deepCopy(groups map[int]Servers) map[int]Servers {
	newGroups := make(map[int]Servers)
	for gid, servers := range groups {
		newServers := make(Servers, len(servers))
		copy(newServers, servers)
		newGroups[gid] = newServers
	}
	return newGroups
}
