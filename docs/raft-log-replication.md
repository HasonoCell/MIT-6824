# Raft 日志复制调用链路笔记

本文只聚焦一个问题：leader 收到一条新日志后，代码里到底如何唤醒复制协程、如何构造 RPC、如何让 follower 追加日志、以及 leader 如何根据回复推进提交。

对应代码主要在：

- `src/raft/raft.go`
- `src/raft/rpc.go`
- `src/labrpc/labrpc.go`

## 1. 总览

一次普通日志复制的主链路是：

```text
Start(command)
  -> appendNewEntry(command)
  -> BroadcastHeartbeat(false)
  -> replicatorCond[peer].Signal()
  -> replicator(peer) 被唤醒
  -> needReplicating(peer)
  -> replicateOneRound(peer)
  -> genAppendEntriesRequest(prevLogIndex)
  -> sendAppendEntries(peer, request, response)
  -> labrpc ClientEnd.Call(...)
  -> follower.AppendEntries(request, response)
  -> leader.handleAppendEntriesResponse(peer, request, response)
  -> advanceCommitIndexForLeader()
  -> applyCond.Signal()
  -> applier()
  -> applyCh <- ApplyMsg
```

核心点：

- `Signal()` 不传日志数据。
- 日志数据已经在 `appendNewEntry()` 写进 leader 的 `rf.logs`。
- `Signal()` 只是唤醒“负责某个 follower 的复制 goroutine”。
- 复制 goroutine 醒来后，根据 `nextIndex[peer]` 从 `rf.logs` 里切出该 follower 缺失的日志，再构造 `AppendEntries` RPC。

## 2. Start：新日志进入 leader

入口是 `Start(command)`。

```go
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.state != StateLeader {
		return -1, -1, false
	}
	newLog := rf.appendNewEntry(command)
	rf.BroadcastHeartbeat(false)
	return newLog.Index, newLog.Term, true
}
```

这里有两个动作：

1. `appendNewEntry(command)`：把日志追加到 leader 本地。
2. `BroadcastHeartbeat(false)`：唤醒每个 follower 的复制协程。

`appendNewEntry()`：

```go
func (rf *Raft) appendNewEntry(command interface{}) Entry {
	lastLog := rf.getLastLog()
	newLog := Entry{lastLog.Index + 1, rf.currentTerm, command}
	rf.logs = append(rf.logs, newLog)
	rf.matchIndex[rf.me], rf.nextIndex[rf.me] = newLog.Index, newLog.Index+1
	rf.persist()
	return newLog
}
```

这一步完成后，leader 状态已经变化：

```text
rf.logs              新增一条 Entry
rf.matchIndex[me]    更新到新日志 index
rf.nextIndex[me]     更新到新日志 index + 1
persister            持久化 currentTerm/votedFor/logs
```

注意：此时还没有给 follower 发 RPC。

## 3. BroadcastHeartbeat(false)：唤醒复制协程

`BroadcastHeartbeat()`：

```go
func (rf *Raft) BroadcastHeartbeat(isHeartBeat bool) {
	for peer := range rf.peers {
		if peer == rf.me {
			continue
		}
		if isHeartBeat {
			go rf.replicateOneRound(peer)
		} else {
			rf.replicatorCond[peer].Signal()
		}
	}
}
```

当 `Start()` 调用它时，参数是 `false`，所以走：

```go
rf.replicatorCond[peer].Signal()
```

三节点中，如果 `S0` 是 leader，会执行：

```text
replicatorCond[1].Signal()
replicatorCond[2].Signal()
```

这里的 `Signal()` 只负责唤醒对应 peer 的复制协程，不携带日志内容。

## 4. replicator：每个 follower 一个复制协程

复制协程在 `Make()` 中创建：

```go
for i := 0; i < len(peers); i++ {
	rf.matchIndex[i], rf.nextIndex[i] = 0, lastLog.Index+1
	if i != rf.me {
		rf.replicatorCond[i] = sync.NewCond(&sync.Mutex{})
		go rf.replicator(i)
	}
}
```

如果当前节点是 `S0`，则会启动：

```text
go rf.replicator(1)
go rf.replicator(2)
```

`replicator(peer)`：

```go
func (rf *Raft) replicator(peer int) {
	rf.replicatorCond[peer].L.Lock()
	defer rf.replicatorCond[peer].L.Unlock()
	for rf.killed() == false {
		for !rf.needReplicating(peer) {
			rf.replicatorCond[peer].Wait()
		}
		rf.replicateOneRound(peer)
	}
}
```

`Wait()` 的语义：

```text
释放 replicatorCond[peer].L
当前 goroutine 睡眠
收到 Signal 后醒来
重新拿回 replicatorCond[peer].L
从 Wait 返回
重新检查 needReplicating(peer)
```

所以 `Signal()` 唤醒的就是这里。

## 5. needReplicating：醒来后是否真的复制

```go
func (rf *Raft) needReplicating(peer int) bool {
	rf.mu.RLock()
	defer rf.mu.RUnlock()
	return rf.state == StateLeader && rf.matchIndex[peer] < rf.getLastLog().Index
}
```

条件是：

```text
当前节点仍然是 leader
并且 follower 的 matchIndex 小于 leader 的最后日志 index
```

例如 leader 有一条新日志：

```text
leader lastLog.Index = 1
matchIndex[1] = 0
matchIndex[2] = 0
```

那么：

```text
needReplicating(1) == true
needReplicating(2) == true
```

两个复制协程都会进入 `replicateOneRound(peer)`。

即使某次 `Signal()` 丢了，也不会破坏正确性。因为正确性依赖的是状态条件 `matchIndex[peer] < lastLog.Index`，不是依赖每个 `Signal()` 都被可靠接收。

## 6. replicateOneRound：构造并发送 RPC

```go
func (rf *Raft) replicateOneRound(peer int) {
	rf.mu.RLock()
	if rf.state != StateLeader {
		rf.mu.RUnlock()
		return
	}
	prevLogIndex := rf.nextIndex[peer] - 1
	if prevLogIndex < rf.getFirstLog().Index {
		request := rf.genInstallSnapshotRequest()
		rf.mu.RUnlock()
		response := new(InstallSnapshotResponse)
		if rf.sendInstallSnapshot(peer, request, response) {
			rf.mu.Lock()
			rf.handleInstallSnapshotResponse(peer, request, response)
			rf.mu.Unlock()
		}
	} else {
		request := rf.genAppendEntriesRequest(prevLogIndex)
		rf.mu.RUnlock()
		response := new(AppendEntriesResponse)
		if rf.sendAppendEntries(peer, request, response) {
			rf.mu.Lock()
			rf.handleAppendEntriesResponse(peer, request, response)
			rf.mu.Unlock()
		}
	}
}
```

这里有两个分支：

- `prevLogIndex < getFirstLog().Index`：follower 落后到 leader 已经没有对应日志，只能发快照。
- 否则：发普通 `AppendEntries`。

关键状态是：

```go
prevLogIndex := rf.nextIndex[peer] - 1
```

`nextIndex[peer]` 表示 leader 认为“下一条应该发给该 follower 的日志 index”。

如果：

```text
nextIndex[1] = 1
```

那么：

```text
prevLogIndex = 0
```

leader 会发送 `prevLogIndex` 之后的日志。

## 7. genAppendEntriesRequest：从 rf.logs 切出 entries

```go
func (rf *Raft) genAppendEntriesRequest(prevLogIndex int) *AppendEntriesRequest {
	firstIndex := rf.getFirstLog().Index
	entries := make([]Entry, len(rf.logs[prevLogIndex+1-firstIndex:]))
	copy(entries, rf.logs[prevLogIndex+1-firstIndex:])
	return &AppendEntriesRequest{
		Term:         rf.currentTerm,
		LeaderId:     rf.me,
		PrevLogIndex: prevLogIndex,
		PrevLogTerm:  rf.logs[prevLogIndex-firstIndex].Term,
		Entries:      entries,
		LeaderCommit: rf.commitIndex,
	}
}
```

这里才真正把日志数据放进 RPC。

假设：

```text
firstIndex = 0
prevLogIndex = 0
rf.logs = [
  Entry{Index:0, Term:0, Command:nil},
  Entry{Index:1, Term:1, Command:"x=1"},
]
```

那么：

```go
entries := rf.logs[1:]
```

RPC 内容为：

```text
Term         = 1
LeaderId     = 0
PrevLogIndex = 0
PrevLogTerm  = 0
Entries      = [{Index:1, Term:1, Command:"x=1"}]
LeaderCommit = 0
```

`PrevLogIndex` 和 `PrevLogTerm` 用于让 follower 检查日志前缀是否和 leader 匹配。

---

**所以可以发现其实 logs 的复制有两部分的检查：一是看某一个 follower 是否真的需要复制日志，检查该 follower 的已同步的日志 `matchIndex` 是小于当前 leader 最后一条日志，即 `matchIndex[peer] < rf.getLastLog().Index`；二是确定需要复制日志了，那么需要被复制的那部分日志是否存在于当前 leader 的 logs 中，即判断 `prevLogIndex := rf.nextIndex[peer] - 1` 这个 `prevLogIndex` 是否小于 leader 的第一条日志，从而区分走快照还是直接 logs 中截取**

---

## 8. sendAppendEntries：进入 labrpc

```go
func (rf *Raft) sendAppendEntries(server int, request *AppendEntriesRequest, response *AppendEntriesResponse) bool {
	return rf.peers[server].Call("Raft.AppendEntries", request, response)
}
```

RPC 进入 `labrpc.ClientEnd.Call()`：

```go
req.svcMeth = svcMeth
req.argsType = reflect.TypeOf(args)
req.replyCh = make(chan replyMsg)
qe.Encode(args)
req.args = qb.Bytes()
...
e.ch <- req
...
rep := <-req.replyCh
```

`labrpc` 会：

1. 编码 request。
2. 通过 `Network.endCh` 投递请求。
3. 根据 endpoint 找到目标 server。
4. 反射调用目标节点的 `Raft.AppendEntries`。
5. 编码 response。
6. 通过 `replyCh` 返回给发送方。

所以调用链是：

```text
leader.sendAppendEntries
  -> leader.peers[follower].Call("Raft.AppendEntries", ...)
  -> labrpc.Network.processReq
  -> Server.dispatch
  -> Service.dispatch
  -> follower.AppendEntries
```

## 9. follower.AppendEntries：接收并追加日志

```go
func (rf *Raft) AppendEntries(request *AppendEntriesRequest, response *AppendEntriesResponse) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	defer rf.persist()
```

Follower 持锁处理 RPC，结束时持久化。

先检查 term：

```go
if request.Term < rf.currentTerm {
	response.Term, response.Success = rf.currentTerm, false
	return
}

if request.Term > rf.currentTerm {
	rf.currentTerm, rf.votedFor = request.Term, -1
}

rf.ChangeState(StateFollower)
rf.electionTimer.Reset(RandomizedElectionTimeout())
```

含义：

- 老 leader 的请求拒绝。
- 更高 term 的请求会更新本地 term。
- 收到合法 leader 消息后转为 follower 并重置选举超时。

然后检查日志匹配：

```go
if !rf.matchLog(request.PrevLogTerm, request.PrevLogIndex) {
	response.Term, response.Success = rf.currentTerm, false
	...
	return
}
```

`matchLog()`：

```go
func (rf *Raft) matchLog(term, index int) bool {
	return index <= rf.getLastLog().Index && rf.logs[index-rf.getFirstLog().Index].Term == term
}
```

如果 follower 在 `PrevLogIndex` 位置没有日志，或者该位置 term 不等于 `PrevLogTerm`，则拒绝本次追加。

如果匹配，则追加或覆盖冲突日志：

```go
firstIndex := rf.getFirstLog().Index
for index, entry := range request.Entries {
	if entry.Index-firstIndex >= len(rf.logs) || rf.logs[entry.Index-firstIndex].Term != entry.Term {
		rf.logs = shrinkEntriesArray(append(rf.logs[:entry.Index-firstIndex], request.Entries[index:]...))
		break
	}
}
```

含义：

- 已经存在且 term 相同的日志，不重复写。
- 一旦发现同 index 但 term 不同，说明 follower 后续日志是错误分支，截断并替换成 leader 的日志。
- 如果 follower 日志较短，则直接追加 leader 发来的 entries。

最后推进 follower 的提交进度：

```go
rf.advanceCommitIndexForFollower(request.LeaderCommit)
response.Term, response.Success = rf.currentTerm, true
```

Follower 根据 leader 的 `LeaderCommit` 推进自己的 `commitIndex`。

## 10. 日志冲突：问题如何产生，如何修复

日志冲突通常来自 leader 更替。

一个典型场景：

```text
S0 是旧 leader，在 term=2 追加了日志 index=3，但还没复制到多数派就宕机。
S1 成为新 leader，在 term=3 也追加了 index=3。
S0 后来恢复，或者某个 follower 上仍保留旧 leader 的 index=3 term=2 日志。
```

此时不同节点在同一个 index 上可能有不同 term：

```text
leader S1 logs:
  index 1 term 1
  index 2 term 1
  index 3 term 3
  index 4 term 3

follower S2 logs:
  index 1 term 1
  index 2 term 1
  index 3 term 2
  index 4 term 2
```

Raft 的修复策略是：

```text
leader 的日志是权威来源。
follower 如果发现自己的日志和 leader 在某个位置不一致，就拒绝本次 AppendEntries。
leader 根据 follower 返回的冲突信息回退 nextIndex。
下一轮 AppendEntries 找到共同前缀后，follower 截断错误分支并追加 leader 的日志。
```

### 10.1 冲突检测靠 PrevLogIndex/PrevLogTerm

leader 构造 `AppendEntriesRequest` 时会带：

```text
PrevLogIndex = nextIndex[peer] - 1
PrevLogTerm  = leader 在 PrevLogIndex 位置的 term
Entries      = PrevLogIndex 后面的日志
```

follower 收到后先检查：

```go
if !rf.matchLog(request.PrevLogTerm, request.PrevLogIndex) {
	response.Term, response.Success = rf.currentTerm, false
	...
	return
}
```

`matchLog()`：

```go
func (rf *Raft) matchLog(term, index int) bool {
	return index <= rf.getLastLog().Index && rf.logs[index-rf.getFirstLog().Index].Term == term
}
```

也就是说，follower 必须满足：

```text
本地存在 PrevLogIndex
并且本地 logs[PrevLogIndex].Term == PrevLogTerm
```

如果不满足，说明 follower 和 leader 在 `PrevLogIndex` 这个位置之前还没对齐，不能直接追加 `Entries`。

### 10.2 follower 日志太短

第一种失败：follower 根本没有 `PrevLogIndex` 对应日志。

代码：

```go
lastIndex := rf.getLastLog().Index
if lastIndex < request.PrevLogIndex {
	response.ConflictTerm, response.ConflictIndex = -1, lastIndex+1
}
```

含义：

```text
leader 以为 follower 至少有 PrevLogIndex。
但 follower 的最后日志 index 比 PrevLogIndex 还小。
follower 告诉 leader：我太短了，你下次从 lastIndex+1 开始发。
```

例如：

```text
leader 发送：
  PrevLogIndex = 8
  PrevLogTerm  = 4

follower 实际：
  lastIndex = 5
```

follower 返回：

```text
Success = false
ConflictTerm = -1
ConflictIndex = 6
```

leader 收到后会把：

```text
nextIndex[peer] = 6
```

下一轮 leader 会尝试从 index 6 前面的位置开始匹配。

### 10.3 follower 在 PrevLogIndex 有日志，但 term 不一致

第二种失败：follower 有 `PrevLogIndex`，但该位置 term 和 leader 不同。

代码：

```go
firstIndex := rf.getFirstLog().Index
response.ConflictTerm = rf.logs[request.PrevLogIndex-firstIndex].Term
index := request.PrevLogIndex - 1
for index >= firstIndex && rf.logs[index-firstIndex].Term == response.ConflictTerm {
	index--
}
response.ConflictIndex = index
```

这段代码做了两件事：

1. 找到 follower 在 `PrevLogIndex` 上的冲突 term。
2. 往前跳过 follower 上所有同一个冲突 term 的日志，得到一个回退位置。

注意：这里的 `ConflictIndex` 是冲突 term 段之前的 index，而不是该 term 的第一个 index。本实现的 leader 会先设置：

```go
rf.nextIndex[peer] = response.ConflictIndex
```

然后如果 leader 自己也有 `ConflictTerm`，会再修正到 leader 中该 term 最后一条日志的后一位：

```go
if response.ConflictTerm != -1 {
	firstIndex := rf.getFirstLog().Index
	for i := request.PrevLogIndex; i >= firstIndex; i-- {
		if rf.logs[i-firstIndex].Term == response.ConflictTerm {
			rf.nextIndex[peer] = i + 1
			break
		}
	}
}
```

这就是 6.824 常见的快速回退优化：不必每次只把 `nextIndex` 减一，而是按 term 跳。

### 10.4 leader 如何处理失败回复

失败回复在 `handleAppendEntriesResponse()` 中处理：

```go
if response.Term > rf.currentTerm {
	rf.ChangeState(StateFollower)
	rf.currentTerm, rf.votedFor = response.Term, -1
	rf.persist()
} else if response.Term == rf.currentTerm {
	rf.nextIndex[peer] = response.ConflictIndex
	if response.ConflictTerm != -1 {
		firstIndex := rf.getFirstLog().Index
		for i := request.PrevLogIndex; i >= firstIndex; i-- {
			if rf.logs[i-firstIndex].Term == response.ConflictTerm {
				rf.nextIndex[peer] = i + 1
				break
			}
		}
	}
}
```

分两种情况：

1. `response.Term > currentTerm`

```text
说明 follower 知道更新的任期。
当前 leader 已经过时，必须退回 follower。
```

2. `response.Term == currentTerm`

```text
说明还是同一任期，只是日志不匹配。
leader 根据 ConflictTerm/ConflictIndex 回退 nextIndex[peer]。
```

### 10.5 冲突修复示例：follower 日志太短

假设：

```text
leader logs:
  1:t1 2:t1 3:t2 4:t2 5:t3 6:t3

follower logs:
  1:t1 2:t1 3:t2
```

leader 以为 follower 已经复制到 5，所以：

```text
nextIndex[follower] = 6
prevLogIndex = 5
PrevLogTerm = 3
Entries = [6:t3]
```

follower 检查：

```text
lastIndex = 3
lastIndex < PrevLogIndex(5)
```

返回：

```text
Success = false
ConflictTerm = -1
ConflictIndex = 4
```

leader 处理：

```text
nextIndex[follower] = 4
```

下一轮：

```text
prevLogIndex = 3
PrevLogTerm = 2
Entries = [4:t2, 5:t3, 6:t3]
```

follower 在 index 3 term 2 匹配，于是追加 index 4..6。

### 10.6 冲突修复示例：同 index 不同 term

假设：

```text
leader logs:
  1:t1 2:t1 3:t3 4:t3 5:t3

follower logs:
  1:t1 2:t1 3:t2 4:t2
```

leader 初始认为 follower 可以从 index 5 开始：

```text
nextIndex[follower] = 5
prevLogIndex = 4
PrevLogTerm = 3
Entries = [5:t3]
```

follower 在 index 4 有日志，但 term 是 2，不等于 leader 的 3：

```text
follower logs[4].Term = 2
PrevLogTerm = 3
```

follower 返回冲突信息：

```text
ConflictTerm = 2
```

并从 index 3、4 这一段连续的 term 2 往前跳，最终得到：

```text
ConflictIndex = 2
```

leader 收到后：

```text
nextIndex[follower] = 2
```

然后尝试在自己的日志里找 `ConflictTerm=2`。leader 没有 term 2，所以保持这个回退结果。下一轮：

```text
nextIndex = 2
prevLogIndex = 1
PrevLogTerm = 1
Entries = [2:t1, 3:t3, 4:t3, 5:t3]
```

follower 在 index 1 term 1 匹配，进入追加阶段。

追加阶段代码：

```go
for index, entry := range request.Entries {
	if entry.Index-firstIndex >= len(rf.logs) || rf.logs[entry.Index-firstIndex].Term != entry.Term {
		rf.logs = shrinkEntriesArray(append(rf.logs[:entry.Index-firstIndex], request.Entries[index:]...))
		break
	}
}
```

处理结果：

```text
index 2: leader 和 follower 都是 t1，不动
index 3: leader 是 t3，follower 是 t2，发现冲突
截断 follower 从 index 3 开始的旧日志
追加 leader 的 [3:t3, 4:t3, 5:t3]
```

最终 follower 变成：

```text
1:t1 2:t1 3:t3 4:t3 5:t3
```

和 leader 对齐。

### 10.7 如果 leader 也有 follower 的 ConflictTerm

再看一种更能体现快速回退的情况：

```text
leader logs:
  1:t1 2:t1 3:t2 4:t2 5:t3 6:t3

follower logs:
  1:t1 2:t1 3:t2 4:t2 5:t2 6:t2
```

leader 发送：

```text
prevLogIndex = 6
PrevLogTerm = 3
```

follower 在 index 6 的 term 是 2，返回：

```text
ConflictTerm = 2
ConflictIndex = 2
```

leader 发现自己也有 term 2，于是从 `request.PrevLogIndex` 往前找自己日志里 term 2 的最后位置：

```text
leader term 2 最后位置是 index 4
nextIndex[follower] = 4 + 1 = 5
```

下一轮 leader 从 index 5 开始发：

```text
prevLogIndex = 4
PrevLogTerm = 2
Entries = [5:t3, 6:t3]
```

follower 在 index 4 term 2 匹配。进入追加阶段后，发现 index 5 term 不同，截断 follower 的 index 5..6，再追加 leader 的 index 5..6。

这比 `nextIndex--` 一次次试：

```text
6 -> 5 -> 4 -> ...
```

要快得多。

### 10.8 冲突解决的最终不变量

无论冲突怎么产生，修复后的目标都是：

```text
找到 leader 和 follower 的最长共同日志前缀。
从第一个不一致的位置开始，follower 删除自己的错误后缀。
follower 追加 leader 的后缀。
```

代码里对应三步：

1. 用 `PrevLogIndex/PrevLogTerm` 找共同前缀是否成立。
2. 不成立时用 `ConflictTerm/ConflictIndex` 回退 `nextIndex`。
3. 成立后用 append 截断覆盖：

```go
rf.logs = shrinkEntriesArray(append(rf.logs[:entry.Index-firstIndex], request.Entries[index:]...))
```

最终保证：

```text
只要 leader 持续存活并能和 follower 通信，follower 的日志会被修正为 leader 日志的前缀。
```

整个链路就是：
1. follower 拒绝 AppendEntries，告诉 leader 冲突 term 和回退位置。
2. leader 回退 nextIndex，重新找两边共同前缀。
3. 一旦 PrevLogIndex/PrevLogTerm 匹配，说明共同前缀找到了。
4. follower 从第一个不一致的位置截断自己的后缀。
5. follower 追加 leader 的后缀。

## 11. leader 处理成功回复

RPC 返回后，leader 执行：

```go
if rf.sendAppendEntries(peer, request, response) {
	rf.mu.Lock()
	rf.handleAppendEntriesResponse(peer, request, response)
	rf.mu.Unlock()
}
```

`handleAppendEntriesResponse()`：

```go
func (rf *Raft) handleAppendEntriesResponse(peer int, request *AppendEntriesRequest, response *AppendEntriesResponse) {
	if rf.state == StateLeader && rf.currentTerm == request.Term {
		if response.Success {
			rf.matchIndex[peer] = request.PrevLogIndex + len(request.Entries)
			rf.nextIndex[peer] = rf.matchIndex[peer] + 1
			rf.advanceCommitIndexForLeader()
		} else {
			...
		}
	}
}
```

先检查：

```go
rf.state == StateLeader && rf.currentTerm == request.Term
```

这是为了丢弃过期 RPC 回复。RPC 可能乱序、延迟，回来时当前节点可能已经不是 leader，或者 term 已变化。

成功时：

```text
matchIndex[peer] = 本次确认复制到的最大 index
nextIndex[peer]  = matchIndex[peer] + 1
```

然后尝试提交：

```go
rf.advanceCommitIndexForLeader()
```

## 12. leader 根据多数派推进 commitIndex

```go
func (rf *Raft) advanceCommitIndexForLeader() {
	n := len(rf.matchIndex)
	srt := make([]int, n)
	copy(srt, rf.matchIndex)
	insertionSort(srt)
	newCommitIndex := srt[n-(n/2+1)]
	if newCommitIndex > rf.commitIndex {
		if rf.matchLog(rf.currentTerm, newCommitIndex) {
			rf.commitIndex = newCommitIndex
			rf.applyCond.Signal()
		}
	}
}
```

三节点时，多数派是 2 个。假设：

```text
matchIndex = [1, 1, 0]
```

排序后：

```text
[0, 1, 1]
```

多数派位置是：

```text
newCommitIndex = 1
```

然后必须满足：

```go
rf.matchLog(rf.currentTerm, newCommitIndex)
```

也就是只能用当前 term 的日志直接推进提交。这是 Raft safety 的关键规则。

提交后：

```go
rf.applyCond.Signal()
```

唤醒 `applier()`。

## 13. applier：提交日志交给上层

```go
func (rf *Raft) applier() {
	for rf.killed() == false {
		rf.mu.Lock()
		for rf.lastApplied >= rf.commitIndex {
			rf.applyCond.Wait()
		}
		firstIndex, commitIndex, lastApplied := rf.getFirstLog().Index, rf.commitIndex, rf.lastApplied
		entries := make([]Entry, commitIndex-lastApplied)
		copy(entries, rf.logs[lastApplied+1-firstIndex:commitIndex+1-firstIndex])
		rf.mu.Unlock()

		for _, entry := range entries {
			rf.applyCh <- ApplyMsg{
				CommandValid: true,
				Command:      entry.Command,
				CommandTerm:  entry.Term,
				CommandIndex: entry.Index,
			}
		}

		rf.mu.Lock()
		rf.lastApplied = Max(rf.lastApplied, commitIndex)
		rf.mu.Unlock()
	}
}
```

关键点：

- `commitIndex` 表示已经提交到哪里。
- `lastApplied` 表示已经交给上层状态机到哪里。
- 只有 `commitIndex > lastApplied` 时才 apply。
- 发送 `applyCh` 前先释放 `rf.mu`，避免上层阻塞导致 Raft 内部锁死。

## 14. 三节点一次日志复制示例

假设：

```text
S0 是 leader
S1、S2 是 follower
term = 1

S0.logs = [dummy{Index:0, Term:0}]
S0.matchIndex = [0,0,0]
S0.nextIndex  = [1,1,1]
S0.commitIndex = 0
```

客户端向 `S0` 提交：

```text
command = "x=1"
```

### 14.1 S0 Start

`S0.Start("x=1")` 调用 `appendNewEntry()`：

```text
S0.logs = [
  dummy{Index:0, Term:0},
  Entry{Index:1, Term:1, Command:"x=1"},
]

S0.matchIndex = [1,0,0]
S0.nextIndex  = [2,1,1]
```

然后调用：

```go
BroadcastHeartbeat(false)
```

执行：

```text
replicatorCond[1].Signal()
replicatorCond[2].Signal()
```

### 14.2 S0 的 replicator(1) 被唤醒

`needReplicating(1)`：

```text
state == Leader
matchIndex[1] = 0
lastLog.Index = 1
0 < 1
```

所以进入 `replicateOneRound(1)`。

计算：

```text
prevLogIndex = nextIndex[1] - 1 = 0
```

构造 RPC：

```text
AppendEntriesRequest{
  Term:         1,
  LeaderId:     0,
  PrevLogIndex: 0,
  PrevLogTerm:  0,
  Entries:      [{Index:1, Term:1, Command:"x=1"}],
  LeaderCommit: 0,
}
```

### 14.3 S1 AppendEntries

S1 收到请求：

```text
request.Term = 1
request.PrevLogIndex = 0
request.PrevLogTerm = 0
```

S1 本地 dummy 日志匹配：

```text
logs[0].Index = 0
logs[0].Term = 0
```

因此追加 entry：

```text
S1.logs = [
  dummy{Index:0, Term:0},
  Entry{Index:1, Term:1, Command:"x=1"},
]
```

由于 `LeaderCommit=0`，S1 暂不提交。

返回：

```text
Success = true
Term = 1
```

### 14.4 S0 处理 S1 成功回复

S0 更新：

```text
matchIndex[1] = 1
nextIndex[1] = 2
```

此时：

```text
matchIndex = [1,1,0]
```

三节点已有多数派 `S0 + S1` 复制到 index 1。

`advanceCommitIndexForLeader()` 推进：

```text
commitIndex: 0 -> 1
```

并：

```go
applyCond.Signal()
```

### 14.5 S0 applier 应用日志

S0 的 `applier()` 被唤醒：

```text
lastApplied = 0
commitIndex = 1
```

发送：

```text
ApplyMsg{
  CommandValid: true,
  Command: "x=1",
  CommandTerm: 1,
  CommandIndex: 1,
}
```

然后：

```text
lastApplied = 1
```

### 14.6 后续 heartbeat 推进 follower commit

下一轮 heartbeat 发给 S1：

```text
AppendEntriesRequest{
  Term: 1,
  PrevLogIndex: 1,
  PrevLogTerm: 1,
  Entries: [],
  LeaderCommit: 1,
}
```

S1 收到后执行：

```go
advanceCommitIndexForFollower(1)
```

于是：

```text
S1.commitIndex: 0 -> 1
```

S1 的 applier 最终也会发送：

```text
ApplyMsg{Command:"x=1", CommandIndex:1}
```

S2 同理。如果 S2 第一轮没收到日志，leader 会继续通过 `replicator(2)` 根据 `nextIndex[2]` 重试，直到 S2 追上。

## 15. 一句话总结

日志复制不是 `Signal()` 把日志推给 follower。

真正过程是：

```text
leader 先把日志写入 rf.logs
Signal 只是唤醒每个 follower 对应的 replicator goroutine
replicator 根据 nextIndex[peer] 从 rf.logs 切出缺失日志
通过 AppendEntries RPC 发给 follower
follower 检查 PrevLogIndex/PrevLogTerm 后追加或覆盖日志
leader 根据成功回复更新 matchIndex/nextIndex
leader 根据多数派 matchIndex 推进 commitIndex
applier 把 committed log 发给上层 applyCh
```
