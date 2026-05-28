# Lab4 阅读学习笔记

我的总结是，lab3 到 lab4，痛点是数据量一大单机存储不下，所以想到分片存储，将所有数据分为一个个的 shard。一个 shard cluster 有两部分，一是一个所谓的 shard controller cluster，用来充当全局配置中心，区分哪个分片目前归哪个 shard kv cluster 管，从生产级别的要求来举例就比如 zookeeper；另一个也就是 shard kv cluster，即真正用来存储不同分片数据的节点组成的集群。一个 shrad kv cluster 可以存储多个 shard，这点必须要知道，这也是为什么客户端会有 `key -> shardID -> Config.Shards[shardID] -> gid` 这条链路，有了 gid 就可以定位到 group，给服务端发送 command 请求了\*\*

此外，一个分片扩展集群不仅仅需要处理用户的请求，还需要不停协调系统内部的状态，即某个 shard 的归属变了以后，系统怎么把这个变化安全地兑现出来。比如一个 shard，它原来归 group A，后来配置变了，要归 group B，那从 A 到 B 的过程中，系统做了什么？其实总结下来就是：

```text
旧 owner A: Serving -> BePulling -> 清空
新 owner B: 空 -> Pulling -> GCing -> Serving
```

所以除了 Operation Command 用来处理客户端的业务操作请求，其它的 Command 都是为系统内部协调服务的：

- Configuration：告诉系统“配置变了”
- InsertShards：告诉系统“新 owner 已经拿到数据了”
- DeleteShards：告诉系统“旧 owner 删完了 / 新 owner 可以收尾了”
- EmptyEntry：只是为了防止系统卡死，不参与数据迁移主逻辑

## 0. 开场：一条 Get 请求的完整链路

在进入细节之前，先抓住一条最重要的主线：**这份 Lab4 实现里的 `Get` 不是本地直接读，而是像 Lab3 一样，也要先进入目标 `shardkv` group 的 Raft 日志。**

一条 `Get(key)` 的完整路径可以先记成下面这张图：

```text
应用
  -> shardkv.Clerk.Get(key)
  -> 用 key2shard(key) 算出 shardID
  -> 用本地缓存的 config 查 shardID 当前归哪个 gid/group
  -> 向该 group 里缓存的 leader 发 ShardKV.Command RPC
  -> leader 做 canServe 检查
  -> 如果能服务，就把这条 OpGet 作为 Raft 日志提交
  -> 日志复制到多数派并提交
  -> 各副本 applier 顺序 apply 这条 OpGet
  -> 在对应 shard 的本地 KV map 上执行 Get(key)
  -> leader 通过 notify channel 唤醒等待中的 RPC handler
  -> 返回 value / ErrNoKey 给客户端
```

把它再展开一点，就是：

1. 客户端先调用 `shardkv.Clerk.Get(key)`，内部会构造一个 `CommandRequest{Key: key, Op: OpGet}`。针对 Put/Append 这种 Command，可能还会带上 value
2. 客户端调用 `key2shard(key)` 算出这个 key 属于哪个逻辑 `shard`。
3. 客户端用自己缓存的 `config` 查 `config.Shards[shardID]`，得到当前负责这个 shard 的 `gid`。
4. 客户端在 `config.Groups[gid]` 里找到这个 group 的一组 server，并优先尝试自己缓存的 `leaderIds[gid]`。
5. 如果打到的节点不是 leader，就会收到 `ErrWrongLeader` 或 RPC 失败，客户端会在同一个 group 内轮询其他副本。
6. 如果打到的节点发现这个 shard 当前不能服务，比如：
    - 客户端配置过期了，找错 group 了
    - 这个 group 虽然理论上拥有该 shard，但 shard 还在 `Pulling/BePulling` 之类的迁移阶段
      那它会返回 `ErrWrongGroup`。
7. 客户端一旦看到 `ErrWrongGroup`，就会回去调用 `shardctrler.Query(-1)` 刷新最新配置，然后重新走一轮路由。
8. 如果请求落到正确的 leader，而且这个 shard 当前可服务，那么 server 会把这条 `OpGet` 包装成 `Operation` 类型的 `Command`，通过 `Execute()` 调 `rf.Start(...)` 提交到该 `gid` 对应的 Raft 组。
9. 这条 `Get` 日志在该 group 内复制、提交之后，会从 `applyCh` 进入 `applier()`。
10. `applier()` 调 `applyOperation()`，再次检查这个 shard 此时是否还能服务；如果可以，就在 `stateMachines[shardID]` 对应的本地 `Shard` 上执行 `Get(key)`。
11. 当前 leader 会把执行结果通过 `notifyChans[index]` 发回给等待中的 RPC handler。
12. 客户端收到 `OK/ErrNoKey` 后返回结果；如果收到 `ErrWrongGroup`，就刷新配置继续重试。

这里最容易先混淆的三个点是：

- `Get` 不是直接读本地内存，而是走一遍目标 group 的 Raft 日志。这是这份实现保证线性一致读的方法。
- `shardctrler` 只负责告诉客户端“这个 shard 现在归哪个 gid 管”，并不直接保存 shard 数据。
- `ErrWrongGroup` 不只表示“客户端找错 group”，也可能表示“group 虽然是对的，但 shard 还没迁移到可服务状态”。

带着这条链路再去读后面的 `shardctrler`、`Execute()`、`applier()`、`Pulling/GCing`，就会更容易把每一块挂到系统全局里。

## 0.5 开场：系统内部协调的完整链路

如果说上一节讲的是“外部一条 `Get` 请求怎么走”，那这一节讲的就是“没有任何用户请求时，系统内部为了完成一次 shard 迁移，自己会怎么协调”。

我们只看一个具体故事：

```text
shard 3 原来归 group A(gid=1)
新配置出来后，shard 3 改归 group B(gid=2)
```

这时系统内部的完整链路可以先记成下面这张图：

```text
shardctrler 产生新配置
  -> group A / group B 的 leader 周期性 Query 下一版配置
  -> 各自在本 group 内提交 Configuration 命令
  -> A: shard 3 从 Serving -> BePulling
  -> B: shard 3 从 空/不拥有 -> Pulling

B 的 leader 发现 shard 3 是 Pulling
  -> 向 A 的 leader 发 GetShardsData RPC
  -> 拉回 shard 数据 + 去重表
  -> 在 B 自己的 group 内提交 InsertShards 命令
  -> B: shard 3 从 Pulling -> GCing

B 的 leader 发现 shard 3 是 GCing
  -> 向 A 的 leader 发 DeleteShardsData RPC
  -> A 在自己的 group 内提交 DeleteShards 命令
  -> A: shard 3 从 BePulling -> 清空(NewShard)
  -> A 返回 OK

B 收到 OK
  -> 在 B 自己的 group 内提交 DeleteShards 命令
  -> B: shard 3 从 GCing -> Serving
```

把它展开成步骤，就是：

1. `shardctrler` 的配置变了，`shard 3` 的 owner 从 `gid=1` 改成了 `gid=2`。此时只是“配置变了”，数据还没搬。
2. 每个 `shardkv` leader 都有后台 `Monitor()` 协程，会定期跑 `configureAction()` 去 `Query(currentConfigNum + 1)`。
3. 一旦拿到下一版配置，leader 不会直接改本地状态，而是先在自己 group 内提交一条 `Configuration` 命令。
4. `Configuration` 日志被 `applier()` 应用后：
   - 对旧 owner A 来说，`shard 3` 会变成 `BePulling`
   - 对新 owner B 来说，`shard 3` 会变成 `Pulling`
5. B 的 leader 周期性跑 `migrationAction()`，发现 `shard 3` 是 `Pulling`，于是去找旧 owner A 拉数据。它调用的是 A 的 `GetShardsData` RPC。
6. A 的 leader 返回两类数据：
   - `shard 3` 的 KV 数据
   - `lastOperations` 去重表快照
7. B 拿到这些数据后，仍然不能直接本地改内存，而是要在 B 自己的 group 内提交一条 `InsertShards` 命令。
8. `InsertShards` 被 `applier()` 应用后，B 正式把这些数据装进自己的复制状态机，并把 `shard 3` 的状态从 `Pulling -> GCing`。
9. 一旦进入 `GCing`，B 就已经可以对外服务了。也就是说，新 owner 不需要等旧 owner 删完数据，自己先开始服务即可。
10. B 的 leader 周期性跑 `gcAction()`，发现 `shard 3` 是 `GCing`，于是向 A 的 leader 发 `DeleteShardsData` RPC。
11. A 收到这个 RPC 后，也不是直接删本地数据，而是要在 A 自己的 group 内提交一条 `DeleteShards` 命令。
12. A 的 `DeleteShards` 被 `applier()` 应用后，`shard 3` 从 `BePulling -> NewShard()`，也就是旧副本被清空。
13. A 返回 `OK` 给 B。
14. B 收到这个 `OK` 后，也会在 B 自己的 group 内再提交一条 `DeleteShards` 命令。
15. B 的 `DeleteShards` 被 `applier()` 应用后，`shard 3` 从 `GCing -> Serving`，迁移彻底完成。

这里最关键的三个理解点是：

- `shardctrler` 只负责发布“谁该拥有哪个 shard”的配置，不负责搬数据。
- 真正搬数据的是 `shardkv` 的 leader 协程，但它们搬完后必须把结果再写成 Raft 日志，整个 group 才算真正完成状态变化。
- 迁移不是一步，而是“改配置 -> 拉数据 -> 新 owner 先开始服务 -> 旧 owner 删除旧副本 -> 双方收尾”这一串状态流转。

你也可以把系统内部协调压缩成一句话：

```text
shardctrler 负责宣布 owner 变化，
shardkv 负责把 owner 变化兑现成真正的数据迁移和状态收尾。
```

## 1. 先看整体：Lab4 到底多了什么

Lab3 只有一个 Raft 组，问题是“怎么做线性一致 KV”。

Lab4 变成了多个 Raft 组，每个组只管一部分 shard，于是系统要额外解决三件事：

- 配置由谁维护。
- shard 从旧组迁到新组时，数据怎么搬。
- 搬迁过程中怎么保持线性一致，而且还能容错。

这份实现的核心做法很明确：

```text
把“配置更新”“分片插入”“分片删除”都建模成 Raft 日志，
让 shardkv 自己也成为一个受 Raft 保护的迁移状态机。
```

## 2. 真实代码里的两层系统

真实源码里，Lab4 的系统边界很清楚：

- `shardctrler`：配置服务，维护 `Config` 序列。
- `shardkv`：分片 KV 服务，负责真正的数据和迁移。

调用关系是：

```text
Clerk
  -> 先向 shardctrler 查当前 config
  -> 根据 key 算出 shard
  -> 找到 shard 当前归属的 gid
  -> 向该 gid 对应的 shardkv group 发请求

shardkv leader
  -> 周期性向 shardctrler 拉新配置
  -> 发现自己需要接手哪些 shard
  -> 向旧 group 拉数据
  -> 通知旧 group 删除旧数据
  -> 所有本地状态变化都通过 Raft 提交
```

## 3. shardctrler：代码上基本就是 Lab3 模型的复用

### 3.1 客户端

`src/shardctrler/client.go` 里的 `Clerk` 结构很简单：

- `leaderId`：缓存当前猜测的 leader
- `clientId`
- `commandId`

`Query/Join/Leave/Move` 最后都会走到 `Clerk.Command()`：

- 把 `(clientId, commandId)` 填进请求
- 向当前 `leaderId` 发 `ShardCtrler.Command`
- 如果 RPC 失败，或返回 `ErrWrongLeader/ErrTimeout`，就轮换 leader 重试
- 只有成功时才 `commandId++`

这和 Lab3 的 client 模型完全一致。

### 3.2 服务端

`src/shardctrler/server.go` 里的 `ShardCtrler` 也基本沿用 Lab3：

- `rf` / `applyCh`
- `stateMachine`
- `lastOperations`
- `notifyChans`

入口函数是 `ShardCtrler.Command()`：

1. 对非 `Query` 请求做快速去重。
2. 调 `rf.Start(Command{request})` 提交 Raft 日志。
3. 用 `notifyChans[index]` 等待 applier 返回执行结果。
4. 超时则返回 `ErrTimeout`。

### 3.3 状态机

真正的配置计算在 `src/shardctrler/configStateMachine.go`。

`MemoryConfigStateMachine` 保存一个 `Configs []Config`，每次 `Join/Leave/Move` 都生成一个新配置。

这里最值得注意的是：这份实现非常认真地处理了“确定性”。

比如 `Join/Leave` 的 rebalance 逻辑会：

- 先把 gid 收集出来排序
- 再按固定顺序选 shard 最少组和最多组

这是必须的，因为同一条 Raft 日志会在所有副本上各自执行一遍。只要配置计算依赖 `map` 的随机遍历顺序，就会把 replicated state machine 做坏。

### 3.4 一个重要事实

这份实现里，`Query` 也会走 Raft，而不是直接本地读。

也就是说，作者在 `shardctrler` 上延续了 Lab3 那种“最简单但性能不最优”的线性一致读策略。

## 4. shardkv：真正复杂的是状态，不是 RPC

读 `src/shardkv/server.go` 时，建议先看 `ShardKV` 结构体，而不是先看 RPC：

```go
type ShardKV struct {
	mu      sync.RWMutex
	dead    int32
	rf      *raft.Raft
	applyCh chan raft.ApplyMsg

	makeEnd func(string) *labrpc.ClientEnd
	gid     int
	sc      *shardctrler.Clerk

	maxRaftState int
	lastApplied  int

	lastConfig    shardctrler.Config
	currentConfig shardctrler.Config

	stateMachines  map[int]*Shard
	lastOperations map[int64]OperationContext
	notifyChans    map[int]chan *CommandResponse
}
```

这里最关键的是四块状态：

- `currentConfig`：当前配置版本。
- `lastConfig`：上一个配置版本，用来知道“应该去哪个旧组拉数据/删数据”。
- `stateMachines[shardID]`：每个 shard 自己的 KV 数据和状态。
- `lastOperations`：去重表，保证客户端写请求 exactly once。

所以 Lab4 的主线不是“一个大 KV map”，而是：

```text
Config 状态
+ shard 状态
+ 每个 shard 的 KV 数据
+ 去重表
```

这些状态一起决定系统行为。

## 5. 这份实现里真正的统一入口是 `Execute()`

在真实代码里，`ShardKV.Command()` 只负责处理普通客户端读写 RPC：

1. 非 `Get` 请求先做快速去重。
2. 如果当前 shard 不能服务，直接返回 `ErrWrongGroup`。
3. 通过 `kv.Execute(NewOperationCommand(request), response)` 进入统一提交流程。

而真正的通用提交流程是 `ShardKV.Execute()`：

- 调 `rf.Start(command)`
- 如果不是 leader，返回 `ErrWrongLeader`
- 注册 `notifyChans[index]`
- 等待 applier 执行结果或超时

这个 `Execute()` 不只服务客户端读写，还被下面这些后台逻辑复用：

- `configureAction()` 提交 `Configuration`
- `migrationAction()` 提交 `InsertShards`
- `gcAction()` 提交 `DeleteShards`
- `checkEntryInCurrentTermAction()` 提交 `EmptyEntry`
- `DeleteShardsData()` 这个 RPC handler 也会通过它提交删除命令

所以真实源码的结构应该理解成：

```text
不同来源的动作
  -> 统一包装成 Command
  -> 统一走 Execute()
  -> 统一进 Raft
  -> 统一由 applier 落地
```

这比“只有客户端请求才进 Raft”要强很多，也更符合 Lab4 的真实复杂度。

## 6. 五种 CommandType 就是五类状态变化

`src/shardkv/common.go` 定义了五种 `CommandType`：

- `Operation`
- `Configuration`
- `InsertShards`
- `DeleteShards`
- `EmptyEntry`

对应构造函数是：

- `NewOperationCommand`
- `NewConfigurationCommand`
- `NewInsertShardsCommand`
- `NewDeleteShardsCommand`
- `NewEmptyEntryCommand`

这里最重要的不是枚举本身，而是设计边界：

```text
只要某个动作会改变 shardkv group 的本地状态，
它就必须被显式编码成一条 Raft 命令。
```

因此：

- 拉到远端 shard 数据本身不算状态变化
- 真正的状态变化是提交 `InsertShards`

同理：

- 收到 GC 请求本身不算状态变化
- 真正的状态变化是提交 `DeleteShards`

## 7. 分片状态机：源码里一共有四个状态

`src/shardkv/common.go` 和 `src/shardkv/shard.go` 定义了：

- `Serving`
- `Pulling`
- `BePulling`
- `GCing`

每个 `Shard` 就两样东西：

- `KV map[string]string`
- `Status ShardStatus`

### 7.1 `canServe()` 的真实条件

真实代码里，能否服务一个 shard 不是只看状态名，而是看这个条件：

```go
return kv.currentConfig.Shards[shardID] == kv.gid &&
       (kv.stateMachines[shardID].Status == Serving ||
        kv.stateMachines[shardID].Status == GCing)
```

所以：

- `Serving` 和 `GCing` 可以服务
- `Pulling` 和 `BePulling` 不可以服务
- 即便某个 shard 的 `Status == Serving`，如果 `currentConfig` 里它不归本 gid，也一样不能服务

### 7.2 四个状态的源码语义

`Serving`

- 默认状态
- 如果当前配置里 shard 归自己，就能对外服务

`Pulling`

- 当前配置里 shard 开始归自己
- 但数据还没从旧 owner 拉过来

`BePulling`

- 旧配置里 shard 归自己
- 新配置里不归自己了
- 自己要保留旧数据，等新 owner 拉走后再删

`GCing`

- 新 owner 已经把数据拉到本地并落了 Raft
- 自己已经可以服务
- 但还要推动旧 owner 删除旧副本

这也是 Challenge 2 能成立的关键点：`GCing` 不会阻塞服务。

## 8. `updateShardStatus()` 的真实逻辑比文档更具体

```go
if kv.currentConfig.Shards[i] != kv.gid && nextConfig.Shards[i] == kv.gid {
	gid := kv.currentConfig.Shards[i]
	if gid != 0 {
		kv.stateMachines[i].Status = Pulling
	}
}
if kv.currentConfig.Shards[i] == kv.gid && nextConfig.Shards[i] != kv.gid {
	gid := nextConfig.Shards[i]
	if gid != 0 {
		kv.stateMachines[i].Status = BePulling
	}
}
```

这里有两个必须按源码记住的细节：

第一，只在旧 gid 或新 gid 不是 `0` 时才标记迁移状态。

这意味着：

- 从 `gid 0 -> 某个真实 gid` 时，不会标成 `Pulling`
- 从某个真实 gid -> `gid 0` 时，不会标成 `BePulling`

原因也合理：

- `gid 0` 代表无效组，没有地方可拉，也没有地方可删
- 初始接手空 shard 时，本地直接用 `NewShard()` 里的空数据即可

第二，`updateShardStatus()` 只负责把 shard 改成 `Pulling` 或 `BePulling`。

它不会设置 `GCing`。`GCing` 是在 `applyInsertShards()` 里，真正导入完数据后才设置的。

这是我上一版笔记里需要纠正的地方之一。

## 9. `applier()` 是整个 shardkv 的状态机中心

真实代码的 `applier()` 有五个分支：

- `Operation`
- `Configuration`
- `InsertShards`
- `DeleteShards`
- `EmptyEntry`

每次收到 `applyCh` 消息后，会先做：

- 如果 `message.CommandIndex <= kv.lastApplied`，直接丢弃，防止 snapshot 恢复后状态回退
- 否则更新 `kv.lastApplied`

然后再根据命令类型调用：

- `applyOperation`
- `applyConfiguration`
- `applyInsertShards`
- `applyDeleteShards`
- `applyEmptyEntry`

最后还有两个通用收尾动作：

- 如果当前节点仍是 leader，且 `message.CommandTerm == currentTerm`，就通知 `notifyChans[index]`
- 如果 Raft 状态太大，就调用 `takeSnapshot()`

所以在真实源码里，`applier()` 不只是“把日志 apply 到 KV”，而是：

```text
整个 shardkv group 的唯一状态落地点
```

## 10. 普通读写：两次检查才能保证正确

`applyOperation()` 的真实代码非常值得看，因为它把 Lab3 的两层检查继续保留到了 Lab4：

第一层，在 RPC 入口 `Command()`：

- 非 `Get` 先查 `lastOperations`
- 不能服务就直接 `ErrWrongGroup`

第二层，在 `applyOperation()`：

- 再次检查 `canServe(shardID)`
- 再次检查是否重复请求

为什么还要在 apply 时再检查一次？

因为请求进入 Raft 到真正 apply 之间，配置可能已经变了，shard 可能已经迁走了。此时：

- 即便入口时 `canServe == true`
- apply 时也可能要返回 `ErrWrongGroup`

这正是源码里的真实语义，而不是“入口检查过一次就够了”。

还有一个微妙但重要的点：

在入口 `Command()` 里，重复写请求的快速返回优先级高于 `canServe()`。

也就是说，如果某个写请求已经成功执行过，后来客户端重试时即便 shard 已经迁走，本组仍然会直接返回旧结果。这符合 exactly once 的目标。

## 11. 配置更新：真实代码的推进条件非常保守

`configureAction()` 的逻辑是：

1. 扫描所有 `stateMachines`
2. 只要有任意一个 shard 的状态不是 `Serving`，就不拉新配置
3. 只有全部是 `Serving`，才去 `kv.sc.Query(currentConfigNum + 1)`
4. 只有拿到严格相邻的下一版配置，才提交 `Configuration`

所以这份实现选择的是：

```text
本组必须先把上一轮迁移完全收尾，再接下一轮配置。
```

这很保守，但状态空间小，调试也容易。

`applyConfiguration()` 也只接受：

```go
nextConfig.Num == kv.currentConfig.Num + 1
```

旧配置、重复配置、跳号配置都不会生效。

## 12. 分片拉取：真正的关键是 `lastConfig` 和 `getShardIDsByStatus()`

`migrationAction()` 会：

1. 扫描所有 `Pulling` shard
2. 调 `getShardIDsByStatus(Pulling)`
3. 按 gid 分组并并发拉取

这里最容易忽略的真实细节在 `getShardIDsByStatus()`：

```go
gid := kv.lastConfig.Shards[i]
```

也就是说，它不是按当前配置分组，而是按 `lastConfig` 里的旧 owner 分组。

这非常关键，因为：

- `Pulling` shard 的当前 owner 是自己
- 但要去拉数据的对象，是旧配置里的 owner

这个函数把“去哪里拉数据”编码得很清楚。

## 13. `GetShardsData()`：这份实现传的是 shard 数据 + 整张去重表

`GetShardsData()` 的真实逻辑是：

- 只有 leader 可以处理
- 如果 `kv.currentConfig.Num < request.ConfigNum`，返回 `ErrNotReady`
- 否则把请求里的所有 shard 做 `deepCopy`
- 再把整个 `lastOperations` 表也做一份深拷贝

注意，这里传的不是“和 shard 精确对应的去重子集”，而是整张 `lastOperations`。

这和文档中的讨论是一致的：作者没有把去重表塞进每个 shard，而是选择了更简单的实现，代价是迁移时会多传一些数据。

## 14. `applyInsertShards()`：真实幂等条件要看两个维度

源码里 `applyInsertShards()` 的接受条件是：

- `shardsInfo.ConfigNum == kv.currentConfig.Num`
- 对应 shard 当前 `Status == Pulling`

满足时它会做三件事：

1. 把拉来的 KV 覆盖进本地 shard
2. 把 shard 状态改成 `GCing`
3. 把远端带来的 `lastOperations` 合并进本地，按 `MaxAppliedCommandId` 取更大值

这部分按真实代码理解，幂等性不是一句“版本相同就能插”就够了。

真正保证不重复覆盖的是：

```text
ConfigNum 要对，
并且 shard 当前还必须处于 Pulling。
```

一旦同样的 `InsertShards` 又来一次，状态通常已经不是 `Pulling`，代码会把它当成重复插入处理掉。

## 15. 分片删除：真实代码是“两边各自提交自己的 DeleteShards”

这一点也需要按真实源码修正。

之前如果只看设计，很容易口头上说成“`DeleteShards` 在新旧 owner 上有双重语义”。这个说法方向没错，但真实代码更准确的描述是：

```text
新 owner 和旧 owner 各自都会提交一条 DeleteShards 命令，
它们的 request 内容可能一样，但属于两个不同 Raft 组里的本地状态变化。
```

### 15.1 新 owner 这一边

`gcAction()` 会扫描 `GCing` shard：

- 按 `lastConfig` 里的旧 gid 分组
- 调远端 `DeleteShardsData`
- 如果远端返回 `OK`，就在本地提交 `NewDeleteShardsCommand(&gcTaskRequest)`

对新 owner 来说，这条 `DeleteShards` 的意义是：

- 旧 owner 已确认删掉旧副本
- 本地 shard 可以从 `GCing -> Serving`

### 15.2 旧 owner 这一边

远端收到 `DeleteShardsData()` 后：

- 如果自己不是 leader，返回 `ErrWrongLeader`
- 如果 `kv.currentConfig.Num > request.ConfigNum`，直接返回 `OK`
- 否则通过 `Execute(NewDeleteShardsCommand(request), &commandResponse)` 在本地提交一条 `DeleteShards`

对旧 owner 来说，这条 `DeleteShards` 的意义是：

- 新 owner 已经拿到数据
- 本地旧 shard 可以删掉
- 状态通常是 `BePulling -> NewShard()`

### 15.3 `applyDeleteShards()` 的真实语义

源码里：

- `Status == GCing` 时，改成 `Serving`
- `Status == BePulling` 时，直接 `kv.stateMachines[shardId] = NewShard()`
- 否则视为重复删除，直接 break

另外还有一个容易漏掉的细节：

如果 `shardsInfo.ConfigNum != kv.currentConfig.Num`，`applyDeleteShards()` 返回的不是 `ErrOutDated`，而是 `OK`。

这是一个非常实用的幂等选择：删除这类操作本来就是收尾动作，过期重放时保持“成功”通常更容易让系统继续前进。

## 16. Snapshot：真实代码会把配置状态一起快照

`takeSnapshot()` 编码的内容不是只有 KV 数据，而是：

- `stateMachines`
- `lastOperations`
- `currentConfig`
- `lastConfig`

这点很重要。因为对 Lab4 来说，配置和迁移状态本身也是状态机的一部分。

`restoreSnapshot()` 也会把这四块状态恢复回来。

如果快照为空，则调用 `initStateMachines()`，确保每个 shard 都至少有一个 `NewShard()`。

所以对这份实现来说，snapshot 压缩的不是“KV 数据”而已，而是：

```text
整个 shardkv 的迁移上下文
```

## 17. Monitor 模型：源码里的四个后台协程

`StartServer()` 里会启动 4 个 monitor：

- `configureAction`
- `migrationAction`
- `gcAction`
- `checkEntryInCurrentTermAction`

统一入口是：

```go
func (kv *ShardKV) Monitor(action func(), timeout time.Duration)
```

逻辑很简单：

- 只有 leader 才执行 `action`
- 执行一轮
- `Sleep(timeout)`
- 再执行下一轮

这里作者没有做复杂的任务调度器，而是选了一个很朴素但很稳的模型：

```text
leader 周期性扫描状态，
发现有事就做，
失败了下轮再试。
```

对 Lab4 这种大量“最终要完成”的后台任务来说，这个模型很合适。

## 18. 空日志检测：源码里真的是 KV 层在补 Raft 的 liveness

`checkEntryInCurrentTermAction()` 直接调用：

```go
if !kv.rf.HasLogInCurrentTerm() {
	kv.Execute(NewEmptyEntryCommand(), &CommandResponse{})
}
```

也就是说，Lab4 的空日志补丁确实是做在 KV 层，而不是 Raft 层自动完成。

它依赖底层 `src/raft/raft.go` 提供的：

```go
func (rf *Raft) HasLogInCurrentTerm() bool
```

语义非常直接：

- 如果 leader 当前 term 还没有任何日志
- 就主动补一条 `EmptyEntry`

这是为了让新 leader 更快拥有当前 term 已提交日志，从而推动状态机追平，避免多 Raft 组之间因为某个 group 长时间不前进而出现活锁。

## 19. 客户端：真实代码缓存的是“每个 gid 的 leader”

`src/shardkv/client.go` 的 `Clerk` 结构和 Lab3 也有一个关键差异：

- Lab3 缓存的是一个全局 `leaderId`
- Lab4 缓存的是 `leaderIds map[int]int`

也就是“每个 gid 一份 leader 猜测”。

真实请求流程是：

1. 根据 key 算出 shard
2. 从当前 `config` 找到 gid
3. 找到这个 gid 对应的一组 server
4. 以 `leaderIds[gid]` 为起点轮询本组 server
5. 如果返回 `OK/ErrNoKey`，成功
6. 如果返回 `ErrWrongGroup`，退出当前 gid 的轮询，回去重新向 `shardctrler` 拉配置
7. 如果整组都失败，也重新拉配置

这正对应 `docs/lab4.md` 里说的那几个客户端要求，而且源码确实是这么写的。

## 20. 按真实源码总结一下幂等性

这份实现的幂等性不是一句空话，而是体现在具体函数里的：

- `ShardCtrler.Command()` / `ShardKV.Command()`：入口快速去重
- `applyOperation()`：apply 时再去重
- `applyConfiguration()`：只接受严格下一版配置
- `applyInsertShards()`：要求版本匹配且状态为 `Pulling`
- `DeleteShardsData()`：如果本地配置已经更大，直接返回 `OK`
- `applyDeleteShards()`：不匹配时也返回 `OK`

所以这份实现真正的思路是：

```text
不要假设“某个 RPC 只会成功一次”，
而要让每类状态变化都能在重复执行时保持安全。
```

## 21. 推荐阅读顺序

如果你现在要对着源码重读，建议按这个顺序：

1. 先读 `src/shardctrler/server.go` 和 `src/shardctrler/configStateMachine.go`
2. 再读 `src/shardkv/common.go`，先把类型和状态枚举记住
3. 接着读 `src/shardkv/server.go` 里的 `Command()`、`Execute()`、`applier()`
4. 然后重点读：
   `updateShardStatus()`
   `getShardIDsByStatus()`
   `applyInsertShards()`
   `applyDeleteShards()`
5. 再看 `migrationAction()` 和 `gcAction()`，把后台流程串起来
6. 最后回头看 `src/shardkv/client.go`

按这个顺序，你会更容易看出：

```text
Lab4 不是“多了几个 RPC”，
而是“每个 shard 变成了一个有迁移生命周期的小状态机”。
```

## 22. 一句话总结

按真实源码来看，这份 Lab4 实现的核心不是某个单点技巧，而是这一整套组合：

- `shardctrler` 负责确定性地产生配置
- `shardkv` 用 `currentConfig + lastConfig + shard.Status` 表达迁移上下文
- 所有本地状态变化统一走 `Execute() -> Raft -> applier()`
- monitor 协程不断把“需要最终完成的副作用”往前推进

如果把这四点看明白，这份 Lab4 实现就算真正读进去了。
