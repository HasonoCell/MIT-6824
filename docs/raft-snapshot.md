# Raft 日志快照机制笔记

本文聚焦 Raft Lab 2D 的日志快照机制：

1. 为什么需要 snapshot。
2. 上层服务如何触发本地日志压缩。
3. leader 如何给落后 follower 发送 `InstallSnapshot`。
4. follower 如何通过 `ApplyMsg` 和 `CondInstallSnapshot()` 安装快照。
5. 快照和持久化如何保持一致。

对应代码主要在：

- `src/raft/raft.go`
- `src/raft/rpc.go`
- `src/raft/util.go`
- `src/raft/persister.go`
- `src/raft/config.go`

## 1. 总览

快照有两条主链路。

本地日志压缩链路：

```text
applier/applyCh 收到已提交日志
  -> 上层服务更新自己的状态机
  -> 上层服务发现需要压缩日志
  -> rf.Snapshot(index, snapshotBytes)
  -> Raft 截断 index 之前的日志
  -> logs[0] 变成 dummy entry，记录 snapshot 边界
  -> persister.SaveStateAndSnapshot(raftState, snapshot)
```

leader 给落后 follower 发快照链路：

```text
leader.replicateOneRound(peer)
  -> prevLogIndex := nextIndex[peer] - 1
  -> prevLogIndex < getFirstLog().Index
  -> genInstallSnapshotRequest()
  -> sendInstallSnapshot(peer, request, response)
  -> follower.InstallSnapshot(request, response)
  -> follower applyCh <- ApplyMsg{SnapshotValid:true, ...}
  -> 上层服务收到 snapshot ApplyMsg
  -> rf.CondInstallSnapshot(term, index, snapshot)
  -> Raft 更新 logs dummy entry / commitIndex / lastApplied
  -> persister.SaveStateAndSnapshot(...)
```

核心点：

- snapshot 是上层状态机的压缩结果，不是 Raft 自己生成业务状态。
- Raft 负责保存 snapshot bytes，并用它截断日志。
- `logs[0]` 是 dummy entry，用来记录 snapshot 的最后 index/term。
- 当 follower 落后到 leader 已经没有旧日志时，leader 只能发 `InstallSnapshot`。
- `SaveStateAndSnapshot()` 必须原子保存 raft state 和 snapshot，防止两者不一致。

## 2. ApplyMsg 中的快照字段

`ApplyMsg` 在 `util.go`：

```go
type ApplyMsg struct {
	CommandValid bool
	Command      interface{}
	CommandTerm  int
	CommandIndex int

	SnapshotValid bool
	Snapshot      []byte
	SnapshotTerm  int
	SnapshotIndex int
}
```

普通日志应用时：

```text
CommandValid = true
Command      = 日志命令
CommandIndex = 日志 index
```

快照安装时：

```text
SnapshotValid = true
Snapshot      = 快照字节
SnapshotTerm  = 快照最后一条日志的 term
SnapshotIndex = 快照最后一条日志的 index
```

也就是说，Raft 和上层服务共用 `applyCh`，但通过 `CommandValid` 和 `SnapshotValid` 区分“提交日志”和“安装快照”。

## 3. Persister 保存什么

`Persister` 在 `persister.go`：

```go
type Persister struct {
	mu        sync.Mutex
	raftstate []byte
	snapshot  []byte
}
```

普通持久化：

```go
func (ps *Persister) SaveRaftState(state []byte) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.raftstate = clone(state)
}
```

快照持久化：

```go
func (ps *Persister) SaveStateAndSnapshot(state []byte, snapshot []byte) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.raftstate = clone(state)
	ps.snapshot = clone(snapshot)
}
```

为什么要用 `SaveStateAndSnapshot()`：

```text
raftstate 里的 logs[0] 记录了 snapshot index/term
snapshot 里保存了上层状态机到该 index 的状态
两者必须同时更新
```

否则可能出现：

```text
raftstate 显示日志已经截断到 index=100
snapshot 实际只包含到 index=80 的状态
```

这种状态恢复后会丢数据。

## 4. Raft 持久化状态里包含 logs

`encodeState()`：

```go
func (rf *Raft) encodeState() []byte {
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	e.Encode(rf.currentTerm)
	e.Encode(rf.votedFor)
	e.Encode(rf.logs)
	return w.Bytes()
}
```

`logs` 被持久化。快照后，`logs` 不再从 index 0 的真实日志开始，而是：

```text
logs[0] = dummy entry
```

这个 dummy entry 记录：

```text
logs[0].Index = snapshot 最后包含的日志 index
logs[0].Term  = snapshot 最后包含的日志 term
logs[0].Command = nil
```

所以所有日志下标转换都必须用：

```go
offset := logIndex - rf.getFirstLog().Index
```

所以这就是为什么 raft 的很多地方都看得到要减去 fistLog.Index 这么个操作～

## 5. 本地 Snapshot：上层服务触发日志压缩

**Raft 不知道业务状态机长什么样，所以它不会主动生成 snapshot。**
上层服务在 apply 之后生成 snapshot bytes，再调用：

```go
rf.Snapshot(index, snapshot)
```

在 raft 测试 harness 中，`applierSnap()` 模拟了上层服务：

```go
if (m.CommandIndex+1)%SnapShotInterval == 0 {
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	v := m.Command
	e.Encode(v)
	cfg.rafts[i].Snapshot(m.CommandIndex, w.Bytes())
}
```

含义：

```text
每隔一段已应用日志
  -> 把上层状态编码成 snapshot bytes
  -> 告诉 Raft：m.CommandIndex 及之前的日志已经包含在 snapshot 中
```

## 6. Snapshot(index, snapshot)：截断本地日志

`Snapshot()`：

```go
// index 表示本次快照从哪里开始截取日志
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	snapshotIndex := rf.getFirstLog().Index
	if index <= snapshotIndex {
		return
	}
	rf.logs = shrinkEntriesArray(rf.logs[index-snapshotIndex:])
	rf.logs[0].Command = nil
	rf.persister.SaveStateAndSnapshot(rf.encodeState(), snapshot)
}
```

关键变量：

```go
snapshotIndex := rf.getFirstLog().Index
```

`snapshotIndex` 是当前已有 snapshot 边界，也就是 `logs[0].Index`。

如果：

```go
index <= snapshotIndex
```

说明上层给的 snapshot 不比当前更新，直接忽略。

真正截断在：

```go
rf.logs = shrinkEntriesArray(rf.logs[index-snapshotIndex:])
rf.logs[0].Command = nil
```

举例：

```text
截断前：
logs[0] = dummy{Index:0, Term:0}
logs[1] = Entry{Index:1, Term:1}
logs[2] = Entry{Index:2, Term:1}
logs[3] = Entry{Index:3, Term:2}
logs[4] = Entry{Index:4, Term:2}
```

上层调用：

```go
Snapshot(3, snapshotBytes)
```

截断后：

```text
logs[0] = dummy{Index:3, Term:2, Command:nil}
logs[1] = Entry{Index:4, Term:2}
```

注意：代码没有显式写 `logs[0].Index = index`。  
因为 `rf.logs[index-snapshotIndex:]` 的第一个元素原本就是 index 对应的日志，它已经带着正确的 `Index` 和 `Term`，这里只需要清空 `Command`，让它成为 dummy。

最后：

```go
rf.persister.SaveStateAndSnapshot(rf.encodeState(), snapshot)
```

同时保存：

```text
新的 raft state：currentTerm/votedFor/截断后的 logs
新的 snapshot bytes
```

## 7. 为什么 logs[0] 必须保留 dummy entry

快照截断后，leader 仍需要和 follower 做日志一致性检查。  
`AppendEntries` 仍然需要：

```text
PrevLogIndex
PrevLogTerm
```

如果 leader 截断到 index=3，那么它虽然不保留 index 1/2 的日志内容，但仍必须知道：

```text
index=3 的 term 是多少
```

因为 follower 追日志时可能会收到：

```text
PrevLogIndex = 3
PrevLogTerm  = 2
```

这就是 dummy entry 的作用：

```text
logs[0].Index = lastIncludedIndex
logs[0].Term  = lastIncludedTerm
```

它保存快照边界的日志元数据，而不保存业务命令。

## 8. leader 什么时候发 InstallSnapshot

日志复制入口仍然是 `replicateOneRound(peer)`：

```go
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
	...
}
```

关键判断：

```go
prevLogIndex < rf.getFirstLog().Index
```

含义：

```text
leader 想从 nextIndex[peer] 开始给 follower 补日志
但 nextIndex[peer] - 1 已经小于 leader 当前日志的第一条 index
说明 follower 需要的日志已经被 leader 快照截断
只能发送 snapshot
```

举例：

```text
leader logs[0].Index = 50
leader 已经丢弃 1..49 的日志

follower nextIndex = 20
prevLogIndex = 19

19 < 50
```

leader 不可能再发送从 20 开始的日志，因为这些日志已经不在内存和持久化 logs 中。  
此时只能发送快照，快照覆盖到 index=50。

## 9. genInstallSnapshotRequest：构造快照 RPC

```go
func (rf *Raft) genInstallSnapshotRequest() *InstallSnapshotRequest {
	firstLog := rf.getFirstLog()
	return &InstallSnapshotRequest{
		Term:              rf.currentTerm,
		LeaderId:          rf.me,
		LastIncludedIndex: firstLog.Index,
		LastIncludedTerm:  firstLog.Term,
		Data:              rf.persister.ReadSnapshot(),
	}
}
```

`InstallSnapshotRequest` 定义在 `rpc.go`：

```go
type InstallSnapshotRequest struct {
	Term              int
	LeaderId          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              []byte
}
```

字段含义：

```text
Term               leader 当前 term
LeaderId           leader 编号
LastIncludedIndex  snapshot 覆盖到的最后日志 index
LastIncludedTerm   snapshot 覆盖到的最后日志 term
Data               上层状态机快照 bytes
```

这里的 `LastIncludedIndex/Term` 就来自 leader 的 `logs[0]`。

## 10. follower.InstallSnapshot：收到快照 RPC

```go
func (rf *Raft) InstallSnapshot(request *InstallSnapshotRequest, response *InstallSnapshotResponse) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	response.Term = rf.currentTerm

	if request.Term < rf.currentTerm {
		return
	}

	if request.Term > rf.currentTerm {
		rf.currentTerm, rf.votedFor = request.Term, -1
		rf.persist()
	}

	rf.ChangeState(StateFollower)
	rf.electionTimer.Reset(RandomizedElectionTimeout())

	if request.LastIncludedIndex <= rf.commitIndex {
		return
	}

	go func() {
		rf.applyCh <- ApplyMsg{
			SnapshotValid: true,
			Snapshot:      request.Data,
			SnapshotTerm:  request.LastIncludedTerm,
			SnapshotIndex: request.LastIncludedIndex,
		}
	}()
}
```

处理步骤：

### 10.1 term 检查

```go
if request.Term < rf.currentTerm {
	return
}
```

旧 leader 的 snapshot 被拒绝。

如果 leader term 更新：

```go
if request.Term > rf.currentTerm {
	rf.currentTerm, rf.votedFor = request.Term, -1
	rf.persist()
}
```

更新本地 term 并持久化。

### 10.2 转 follower 并重置 election timer

```go
rf.ChangeState(StateFollower)
rf.electionTimer.Reset(RandomizedElectionTimeout())
```

`InstallSnapshot` 和 `AppendEntries` 一样，都是合法 leader 的消息。  
收到后要承认 leader，并避免自己超时发起选举。

### 10.3 丢弃过期 snapshot

```go
if request.LastIncludedIndex <= rf.commitIndex {
	return
}
```

如果本地已经提交到更靠后的位置，则这个 snapshot 没有价值，不能让状态倒退。

### 10.4 通过 applyCh 交给上层服务

```go
go func() {
	rf.applyCh <- ApplyMsg{
		SnapshotValid: true,
		Snapshot:      request.Data,
		SnapshotTerm:  request.LastIncludedTerm,
		SnapshotIndex: request.LastIncludedIndex,
	}
}()
```

注意：这里没有直接改 `rf.logs`。  
它先通知上层服务安装 snapshot，因为 snapshot 是上层状态机的内容。

真正改变 Raft 日志边界的是后续 `CondInstallSnapshot()`。

## 11. 上层服务收到 Snapshot ApplyMsg

测试 harness 中的 `applierSnap()` 模拟了上层服务：

```go
if m.SnapshotValid {
	cfg.mu.Lock()
	if cfg.rafts[i].CondInstallSnapshot(m.SnapshotTerm,
		m.SnapshotIndex, m.Snapshot) {
		cfg.logs[i] = make(map[int]interface{})
		r := bytes.NewBuffer(m.Snapshot)
		d := labgob.NewDecoder(r)
		var v int
		if d.Decode(&v) != nil {
			log.Fatalf("decode error\n")
		}
		cfg.logs[i][m.SnapshotIndex] = v
		lastApplied = m.SnapshotIndex
	}
	cfg.mu.Unlock()
}
```

真实 KV 服务中，这一步会是：

```text
解码 snapshot
恢复 KV 状态机
恢复去重表等服务层状态
调用 CondInstallSnapshot() 或在确认后更新 Raft 快照边界
```

这个实现的测试 harness 是先调用 `CondInstallSnapshot()`，返回 true 后再更新测试记录。  
核心语义是：只有 snapshot 仍然新，才安装。

## 12. CondInstallSnapshot：确认并更新 Raft 边界

```go
func (rf *Raft) CondInstallSnapshot(lastIncludedTerm int, lastIncludedIndex int, snapshot []byte) bool {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if lastIncludedIndex <= rf.commitIndex {
		return false
	}

	if lastIncludedIndex > rf.getLastLog().Index {
		rf.logs = make([]Entry, 1)
	} else {
		rf.logs = shrinkEntriesArray(rf.logs[lastIncludedIndex-rf.getFirstLog().Index:])
		rf.logs[0].Command = nil
	}

	rf.logs[0].Term, rf.logs[0].Index = lastIncludedTerm, lastIncludedIndex
	rf.lastApplied, rf.commitIndex = lastIncludedIndex, lastIncludedIndex

	rf.persister.SaveStateAndSnapshot(rf.encodeState(), snapshot)
	return true
}
```

### 12.1 拒绝过期 snapshot

```go
if lastIncludedIndex <= rf.commitIndex {
	return false
}
```

如果 Raft 已经提交到更高 index，则安装这个 snapshot 会让状态回退。

### 12.2 决定是否保留 snapshot 之后的日志

如果 snapshot 比本地最后日志还新：

```go
if lastIncludedIndex > rf.getLastLog().Index {
	rf.logs = make([]Entry, 1)
}
```

说明本地没有任何 snapshot 之后的日志可以保留，只留一个 dummy。

如果本地还有 snapshot 之后的日志：

```go
rf.logs = shrinkEntriesArray(rf.logs[lastIncludedIndex-rf.getFirstLog().Index:])
rf.logs[0].Command = nil
```

保留从 `lastIncludedIndex` 开始的日志，并把第一条变成 dummy。

### 12.3 更新 dummy entry

```go
rf.logs[0].Term, rf.logs[0].Index = lastIncludedTerm, lastIncludedIndex
```

无论本地原来是否有对应日志，都明确写入 snapshot 边界。

### 12.4 推进 commitIndex 和 lastApplied

```go
rf.lastApplied, rf.commitIndex = lastIncludedIndex, lastIncludedIndex
```

安装 snapshot 意味着：

```text
lastIncludedIndex 及之前的状态已经包含在状态机中
因此这些日志视为已提交、已应用
```

### 12.5 原子保存 raft state 和 snapshot

```go
rf.persister.SaveStateAndSnapshot(rf.encodeState(), snapshot)
```

保存内容：

```text
raftstate:
  currentTerm
  votedFor
  logs，其中 logs[0] 是新的 dummy 边界

snapshot:
  上层状态机快照 bytes
```

## 13. leader 处理 InstallSnapshot 回复

发送端在 `replicateOneRound()`：

```go
if rf.sendInstallSnapshot(peer, request, response) {
	rf.mu.Lock()
	rf.handleInstallSnapshotResponse(peer, request, response)
	rf.mu.Unlock()
}
```

处理函数：

```go
func (rf *Raft) handleInstallSnapshotResponse(peer int, request *InstallSnapshotRequest, response *InstallSnapshotResponse) {
	if rf.state == StateLeader && rf.currentTerm == request.Term {
		if response.Term > rf.currentTerm {
			rf.ChangeState(StateFollower)
			rf.currentTerm, rf.votedFor = response.Term, -1
			rf.persist()
		} else {
			rf.matchIndex[peer], rf.nextIndex[peer] = request.LastIncludedIndex, request.LastIncludedIndex+1
		}
	}
}
```

仍然先检查回复是否过期：

```go
rf.state == StateLeader && rf.currentTerm == request.Term
```

如果 follower term 更高，leader 退位。  
否则认为 follower 至少已经安装到 snapshot 边界：

```text
matchIndex[peer] = LastIncludedIndex
nextIndex[peer]  = LastIncludedIndex + 1
```

后续该 follower 会继续通过普通 `AppendEntries` 追 snapshot 之后的日志。

## 14. crash/restart 时如何恢复

测试框架 crash 时会保留 persister 内容：

```go
raftlog := cfg.saved[i].ReadRaftState()
snapshot := cfg.saved[i].ReadSnapshot()
cfg.saved[i] = &Persister{}
cfg.saved[i].SaveStateAndSnapshot(raftlog, snapshot)
```

Raft 重启时在 `Make()` 中：

```go
rf.readPersist(persister.ReadRaftState())
```

`readPersist()`：

```go
rf.currentTerm, rf.votedFor, rf.logs = currentTerm, votedFor, logs
rf.lastApplied, rf.commitIndex = rf.logs[0].Index, rf.logs[0].Index
```

如果此前已经快照到 index=50，则：

```text
logs[0].Index = 50
logs[0].Term  = 对应 term

重启后：
commitIndex = 50
lastApplied = 50
```

上层服务也会从 `ReadSnapshot()` 读出 snapshot bytes 恢复自己的状态机。

## 15. 三节点快照示例

假设：

```text
S0 是 leader
S1 是正常 follower
S2 长时间离线
```

S0/S1 已经提交并应用到 index=50。上层服务觉得日志太大，于是对 S0 调用：

```go
S0.Snapshot(50, snapshotBytes)
```

S0 截断后：

```text
S0.logs[0] = dummy{Index:50, Term:5, Command:nil}
S0.logs[1] = Entry{Index:51, Term:5, ...}
...
S0.persister.snapshot = snapshotBytes
```

S2 重新上线，但它只复制到 index=20。leader 记录：

```text
S0.nextIndex[2] = 21
```

下一轮复制：

```go
prevLogIndex := nextIndex[2] - 1
```

得到：

```text
prevLogIndex = 20
getFirstLog().Index = 50
20 < 50
```

因此 S0 不能发普通 `AppendEntries`，只能发：

```text
InstallSnapshotRequest{
  Term: 6,
  LeaderId: 0,
  LastIncludedIndex: 50,
  LastIncludedTerm: 5,
  Data: snapshotBytes,
}
```

S2 收到后：

```text
term 合法
转 follower
重置 election timer
发现 LastIncludedIndex=50 > commitIndex=20
向 applyCh 发送 SnapshotValid ApplyMsg
```

S2 的上层服务收到 snapshot，恢复状态机，然后调用：

```go
CondInstallSnapshot(5, 50, snapshotBytes)
```

S2 Raft 更新：

```text
logs[0] = dummy{Index:50, Term:5, Command:nil}
commitIndex = 50
lastApplied = 50
persister 同时保存 raftstate 和 snapshot
```

S0 收到 InstallSnapshot 回复后：

```text
matchIndex[2] = 50
nextIndex[2] = 51
```

之后 S0 会继续用普通 `AppendEntries` 给 S2 发送 index=51 之后的日志。

## 16. 一句话总结

快照机制不是替代日志复制，而是日志复制的补充。

```text
正常 follower 落后不多：
  -> leader 用 AppendEntries 发送缺失日志

follower 落后太多，leader 已经截断旧日志：
  -> leader 用 InstallSnapshot 发送状态机快照
  -> follower 安装 snapshot，把状态推进到 LastIncludedIndex
  -> 之后继续用 AppendEntries 复制 snapshot 之后的日志
```

本地压缩靠：

```text
上层服务调用 Snapshot(index, snapshot)
```

远程追赶靠：

```text
leader 在 replicateOneRound 中发现 nextIndex 太旧
  -> sendInstallSnapshot
```

一致性依赖：

```text
logs[0] dummy entry 保存 snapshot 边界 index/term
SaveStateAndSnapshot 原子保存 raftstate 和 snapshot
CondInstallSnapshot 防止安装过期 snapshot 导致状态回退
```
