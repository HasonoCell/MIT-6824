# Raft Leader 选举与心跳机制笔记

本文聚焦两个问题：

1. follower 如何因为超时发起 leader 选举。
2. leader 如何通过心跳维持领导权，并阻止其他节点发起新选举。

对应代码主要在：

- `src/raft/raft.go`
- `src/raft/rpc.go`
- `src/raft/util.go`
- `src/labrpc/labrpc.go`

## 1. 总览

选举主链路：

```text
ticker()
  -> electionTimer.C 到期
  -> ChangeState(StateCandidate)
  -> currentTerm += 1
  -> StartElection()
  -> genRequestVoteRequest()
  -> 并发 sendRequestVote(peer, request, response)
  -> follower.RequestVote(request, response)
  -> candidate 统计 VoteGranted
  -> 多数票后 ChangeState(StateLeader)
  -> BroadcastHeartbeat(true)
```

心跳主链路：

```text
ticker()
  -> heartbeatTimer.C 到期
  -> 当前节点是 leader
  -> BroadcastHeartbeat(true)
  -> go replicateOneRound(peer)
  -> genAppendEntriesRequest(prevLogIndex)
  -> sendAppendEntries(peer, request, response)
  -> follower.AppendEntries(request, response)
  -> follower ChangeState(StateFollower)
  -> follower electionTimer.Reset(...)
  -> leader heartbeatTimer.Reset(...)
```

核心点：

- 选举由 `electionTimer` 触发。
- 心跳由 leader 的 `heartbeatTimer` 触发。
- 心跳本质上也是 `AppendEntries` RPC，只是 `Entries` 通常为空。
- follower 收到合法心跳后会重置 `electionTimer`，因此不会发起新选举。
- candidate 获得多数票后变成 leader，并立即广播心跳。

## 2. 时间参数

时间参数定义在 `util.go`：

```go
const (
	HeartbeatTimeout = 125
	ElectionTimeout  = 1000
)

func StableHeartbeatTimeout() time.Duration {
	return time.Duration(HeartbeatTimeout) * time.Millisecond
}

func RandomizedElectionTimeout() time.Duration {
	return time.Duration(ElectionTimeout+globalRand.Intn(ElectionTimeout)) * time.Millisecond
}
```

含义：

```text
heartbeat timeout = 125ms
election timeout  = [1000ms, 2000ms)
```

为什么选举超时要随机化：

- 如果所有 follower 同时超时，它们会同时变 candidate。
- 同时发起选举容易互相瓜分选票。
- 随机超时可以让某个节点更早发起选举，更容易先拿到多数票。

## 3. 定时器在哪里初始化

在 `Make()` 中：

```go
heartbeatTimer: time.NewTimer(StableHeartbeatTimeout()),
electionTimer:  time.NewTimer(RandomizedElectionTimeout()),
```

随后启动：

```go
go rf.ticker()
```

`ticker()` 是整个选举和心跳的驱动协程。

## 4. ticker：选举和心跳的统一入口

```go
func (rf *Raft) ticker() {
	for rf.killed() == false {
		select {
		case <-rf.electionTimer.C:
			rf.mu.Lock()
			rf.ChangeState(StateCandidate)
			rf.currentTerm += 1
			rf.StartElection()
			rf.electionTimer.Reset(RandomizedElectionTimeout())
			rf.mu.Unlock()
		case <-rf.heartbeatTimer.C:
			rf.mu.Lock()
			if rf.state == StateLeader {
				rf.BroadcastHeartbeat(true)
				rf.heartbeatTimer.Reset(StableHeartbeatTimeout())
			}
			rf.mu.Unlock()
		}
	}
}
```

这里有两个事件：

### 4.1 electionTimer 到期

```go
case <-rf.electionTimer.C:
	rf.mu.Lock()
	rf.ChangeState(StateCandidate)
	rf.currentTerm += 1
	rf.StartElection()
	rf.electionTimer.Reset(RandomizedElectionTimeout())
	rf.mu.Unlock()
```

含义：

```text
长时间没收到合法 leader 的 AppendEntries / InstallSnapshot
  -> 认为当前 leader 不存在或不可达
  -> 自己变 candidate
  -> term 加一
  -> 发起投票
  -> 重置自己的 election timer，防止本轮选举失败后永远卡住
```

### 4.2 heartbeatTimer 到期

```go
case <-rf.heartbeatTimer.C:
	rf.mu.Lock()
	if rf.state == StateLeader {
		rf.BroadcastHeartbeat(true)
		rf.heartbeatTimer.Reset(StableHeartbeatTimeout())
	}
	rf.mu.Unlock()
```

含义：

```text
只有 leader 会周期性发心跳
每次 heartbeatTimer 到期
  -> 给所有 follower 发一轮 AppendEntries
  -> 重置 heartbeatTimer
```

## 5. ChangeState：角色切换时的定时器处理

```go
func (rf *Raft) ChangeState(state NodeState) {
	if rf.state == state {
		return
	}
	rf.state = state
	switch state {
	case StateFollower:
		rf.heartbeatTimer.Stop()
		rf.electionTimer.Reset(RandomizedElectionTimeout())
	case StateCandidate:
	case StateLeader:
		lastLog := rf.getLastLog()
		for i := 0; i < len(rf.peers); i++ {
			rf.matchIndex[i], rf.nextIndex[i] = 0, lastLog.Index+1
		}
		rf.electionTimer.Stop()
		rf.heartbeatTimer.Reset(StableHeartbeatTimeout())
	}
}
```

角色切换的含义：

### 5.1 变成 follower

```go
rf.heartbeatTimer.Stop()
rf.electionTimer.Reset(RandomizedElectionTimeout())
```

follower 不需要发心跳，所以停掉 heartbeat timer。  
follower 需要等待 leader 心跳，所以重置 election timer。

### 5.2 变成 candidate

```go
case StateCandidate:
```

这里没有额外定时器操作。实际的 election timer reset 在 `ticker()` 里做：

```go
rf.electionTimer.Reset(RandomizedElectionTimeout())
```

### 5.3 变成 leader

```go
lastLog := rf.getLastLog()
for i := 0; i < len(rf.peers); i++ {
	rf.matchIndex[i], rf.nextIndex[i] = 0, lastLog.Index+1
}
rf.electionTimer.Stop()
rf.heartbeatTimer.Reset(StableHeartbeatTimeout())
```

leader 不需要选举超时，所以停掉 election timer。  
leader 需要周期性发心跳，所以启动 heartbeat timer。

同时初始化复制状态：

```text
nextIndex[i]  = leader 最后一条日志 index + 1
matchIndex[i] = 0
```

这是 Raft 论文中的 leader 初始化规则。

## 6. StartElection：发起投票

```go
func (rf *Raft) StartElection() {
	request := rf.genRequestVoteRequest()
	grantedVotes := 1
	rf.votedFor = rf.me
	rf.persist()
	for peer := range rf.peers {
		if peer == rf.me {
			continue
		}
		go func(peer int) {
			response := new(RequestVoteResponse)
			if rf.sendRequestVote(peer, request, response) {
				rf.mu.Lock()
				defer rf.mu.Unlock()
				if rf.currentTerm == request.Term && rf.state == StateCandidate {
					if response.VoteGranted {
						grantedVotes += 1
						if grantedVotes > len(rf.peers)/2 {
							rf.ChangeState(StateLeader)
							rf.BroadcastHeartbeat(true)
						}
					} else if response.Term > rf.currentTerm {
						rf.ChangeState(StateFollower)
						rf.currentTerm, rf.votedFor = response.Term, -1
						rf.persist()
					}
				}
			}
		}(peer)
	}
}
```

关键动作：

### 6.1 构造投票请求

```go
request := rf.genRequestVoteRequest()
```

```go
func (rf *Raft) genRequestVoteRequest() *RequestVoteRequest {
	lastLog := rf.getLastLog()
	return &RequestVoteRequest{
		Term:         rf.currentTerm,
		CandidateId:  rf.me,
		LastLogIndex: lastLog.Index,
		LastLogTerm:  lastLog.Term,
	}
}
```

请求里带：

```text
Term          候选人的当前 term
CandidateId   候选人编号
LastLogIndex  候选人最后一条日志 index
LastLogTerm   候选人最后一条日志 term
```

`LastLogIndex/LastLogTerm` 用于让投票方判断 candidate 的日志是否足够新。

### 6.2 给自己投票并持久化

```go
grantedVotes := 1
rf.votedFor = rf.me
rf.persist()
```

`votedFor` 是持久状态。  
如果节点投票后崩溃重启，不能在同一 term 再投给别人。

### 6.3 并发向其他节点发 RequestVote

```go
for peer := range rf.peers {
	if peer == rf.me {
		continue
	}
	go func(peer int) {
		...
	}(peer)
}
```

投票 RPC 并发发送。  
如果串行发送，一个慢节点可能拖住整轮选举。

### 6.4 收到投票回复后检查请求是否过期

```go
if rf.currentTerm == request.Term && rf.state == StateCandidate {
```

这句非常重要。

RPC 可能延迟。收到回复时，本节点可能：

- 已经进入更高 term。
- 已经变成 follower。
- 已经当上 leader。

只有“本地 term 仍等于请求 term，且自己仍是 candidate”时，这个回复才属于当前选举轮次。

### 6.5 多数票后成为 leader

```go
if response.VoteGranted {
	grantedVotes += 1
	if grantedVotes > len(rf.peers)/2 {
		rf.ChangeState(StateLeader)
		rf.BroadcastHeartbeat(true)
	}
}
```

三节点时：

```text
len(peers)/2 = 1
grantedVotes > 1 即至少 2 票
```

候选人自己一票，再拿到任意一个 follower 的票，就能成为 leader。

当选后立即：

```go
rf.BroadcastHeartbeat(true)
```

这一步用于立刻通知其他节点“新 leader 已出现”，尽快重置它们的 election timer，减少重复选举。

### 6.6 发现更高 term 时退回 follower

```go
} else if response.Term > rf.currentTerm {
	rf.ChangeState(StateFollower)
	rf.currentTerm, rf.votedFor = response.Term, -1
	rf.persist()
}
```

如果某个回复携带更高 term，说明系统中已经出现更新任期，本节点必须放弃当前选举。

## 7. RequestVote：投票方如何决定是否投票

```go
func (rf *Raft) RequestVote(request *RequestVoteRequest, response *RequestVoteResponse) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	defer rf.persist()

	if request.Term < rf.currentTerm || (request.Term == rf.currentTerm && rf.votedFor != -1 && rf.votedFor != request.CandidateId) {
		response.Term, response.VoteGranted = rf.currentTerm, false
		return
	}
	if request.Term > rf.currentTerm {
		rf.ChangeState(StateFollower)
		rf.currentTerm, rf.votedFor = request.Term, -1
	}
	if !rf.isLogUpToDate(request.LastLogTerm, request.LastLogIndex) {
		response.Term, response.VoteGranted = rf.currentTerm, false
		return
	}
	rf.votedFor = request.CandidateId
	rf.electionTimer.Reset(RandomizedElectionTimeout())
	response.Term, response.VoteGranted = rf.currentTerm, true
}
```

投票判断分三层：

### 7.1 term 小，拒绝

```go
if request.Term < rf.currentTerm {
	response.Term, response.VoteGranted = rf.currentTerm, false
	return
}
```

旧任期 candidate 没资格成为 leader。

### 7.2 同一 term 已投给别人，拒绝

```go
request.Term == rf.currentTerm &&
rf.votedFor != -1 &&
rf.votedFor != request.CandidateId
```

Raft 规则：同一 term 一个节点最多投一票。

### 7.3 请求 term 更高，自己退回 follower

```go
if request.Term > rf.currentTerm {
	rf.ChangeState(StateFollower)
	rf.currentTerm, rf.votedFor = request.Term, -1
}
```

看到更高 term，说明自己过时。无论之前是什么角色，都要接受新 term。

### 7.4 candidate 日志不够新，拒绝

```go
if !rf.isLogUpToDate(request.LastLogTerm, request.LastLogIndex) {
	response.Term, response.VoteGranted = rf.currentTerm, false
	return
}
```

`isLogUpToDate()`：

```go
func (rf *Raft) isLogUpToDate(term, index int) bool {
	lastLog := rf.getLastLog()
	return term > lastLog.Term || (term == lastLog.Term && index >= lastLog.Index)
}
```

判断规则：

```text
candidate 最后一条日志 term 更大 -> 更新
term 相同但 index 更大或相等 -> 更新或一样新
否则 -> candidate 日志落后
```

这是防止日志落后的节点当 leader。

### 7.5 真正投票，并重置 election timer

```go
rf.votedFor = request.CandidateId
rf.electionTimer.Reset(RandomizedElectionTimeout())
response.Term, response.VoteGranted = rf.currentTerm, true
```

注意：只有真正 grant vote 时才 reset election timer。

这个设计能减少不稳定网络下的 liveness 问题。  
如果收到任何投票请求都重置 timer，落后节点可能持续干扰选举，让集群迟迟选不出 leader。

## 8. 心跳本质：空 AppendEntries

leader 心跳来自 `ticker()`：

```go
case <-rf.heartbeatTimer.C:
	rf.mu.Lock()
	if rf.state == StateLeader {
		rf.BroadcastHeartbeat(true)
		rf.heartbeatTimer.Reset(StableHeartbeatTimeout())
	}
	rf.mu.Unlock()
```

`BroadcastHeartbeat(true)`：

```go
if isHeartBeat {
	go rf.replicateOneRound(peer)
}
```

心跳不是单独的 RPC 类型，而是复用 `AppendEntries`。

在 `replicateOneRound(peer)` 里：

```go
prevLogIndex := rf.nextIndex[peer] - 1
request := rf.genAppendEntriesRequest(prevLogIndex)
```

如果 follower 已经追上 leader，则：

```text
nextIndex[peer] = leader.lastLog.Index + 1
prevLogIndex = leader.lastLog.Index
entries = rf.logs[prevLogIndex+1-firstIndex:] = []
```

此时构造出的 `AppendEntriesRequest` 大致是：

```text
Term         = currentTerm
LeaderId     = leader id
PrevLogIndex = leader 最后一条日志 index
PrevLogTerm  = leader 最后一条日志 term
Entries      = []
LeaderCommit = leader.commitIndex
```

`Entries` 为空，所以它就是心跳。

## 9. follower 收到心跳后做什么

心跳进入同一个 `AppendEntries()`：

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

只要请求 term 合法，follower 就会：

```text
转为 follower
重置 election timer
```

这就是心跳维持 leader 权威的核心。

之后仍然会检查日志匹配：

```go
if !rf.matchLog(request.PrevLogTerm, request.PrevLogIndex) {
	...
	return
}
```

即使是心跳，也必须带 `PrevLogIndex/PrevLogTerm`。  
因为心跳同时承担日志一致性检查。如果 follower 日志和 leader 不匹配，心跳会失败，leader 会根据冲突信息回退 `nextIndex`，后续补日志或发快照。

如果匹配，`Entries` 为空，追加循环不会做实际追加：

```go
for index, entry := range request.Entries {
	...
}
```

但 follower 会根据 leader 的提交位置推进自己的 commit：

```go
rf.advanceCommitIndexForFollower(request.LeaderCommit)
```

所以心跳还负责传播 `LeaderCommit`。

## 10. 心跳回复如何影响 leader

leader 发心跳后仍然走：

```go
rf.handleAppendEntriesResponse(peer, request, response)
```

成功时：

```go
rf.matchIndex[peer] = request.PrevLogIndex + len(request.Entries)
rf.nextIndex[peer] = rf.matchIndex[peer] + 1
rf.advanceCommitIndexForLeader()
```

如果是纯心跳，`len(request.Entries) == 0`，所以：

```text
matchIndex[peer] = PrevLogIndex
nextIndex[peer]  = PrevLogIndex + 1
```

这可以刷新 leader 对 follower 日志进度的认识。

失败时：

```go
if response.Term > rf.currentTerm {
	rf.ChangeState(StateFollower)
	rf.currentTerm, rf.votedFor = response.Term, -1
	rf.persist()
}
```

如果 follower 回复了更高 term，leader 立刻退位。

如果 term 相同但日志不匹配：

```go
rf.nextIndex[peer] = response.ConflictIndex
...
```

leader 会回退 `nextIndex[peer]`，下一轮心跳或复制会发送更早的日志。

## 11. 三节点选举示例

假设：

```text
S0, S1, S2
初始都是 follower
currentTerm = 0
votedFor = -1
logs = [dummy{Index:0, Term:0}]
```

### 11.1 S0 先超时

S0 的 `electionTimer` 先到期：

```go
rf.ChangeState(StateCandidate)
rf.currentTerm += 1
rf.StartElection()
```

S0 状态：

```text
state = Candidate
currentTerm = 1
votedFor = 0
grantedVotes = 1
```

构造请求：

```text
RequestVoteRequest{
  Term: 1,
  CandidateId: 0,
  LastLogIndex: 0,
  LastLogTerm: 0,
}
```

并发发给 S1、S2。

### 11.2 S1 收到 RequestVote

S1 检查：

```text
request.Term = 1 > currentTerm = 0
```

于是：

```text
currentTerm = 1
votedFor = -1
state = Follower
```

检查日志是否 up-to-date：

```text
candidate lastLog = index 0 term 0
S1 lastLog        = index 0 term 0
```

一样新，允许投票：

```text
votedFor = 0
reset electionTimer
VoteGranted = true
```

S2 同理。

### 11.3 S0 收到多数票

S0 自己一票，收到 S1 的 true 后：

```text
grantedVotes = 2
2 > 3/2
```

于是：

```go
rf.ChangeState(StateLeader)
rf.BroadcastHeartbeat(true)
```

S0 状态：

```text
state = Leader
currentTerm = 1
nextIndex = [1,1,1]
matchIndex = [0,0,0]
electionTimer stopped
heartbeatTimer reset
```

### 11.4 S0 立即发心跳

`BroadcastHeartbeat(true)` 对 S1、S2 执行：

```go
go rf.replicateOneRound(peer)
```

对 S1 构造心跳：

```text
AppendEntriesRequest{
  Term: 1,
  LeaderId: 0,
  PrevLogIndex: 0,
  PrevLogTerm: 0,
  Entries: [],
  LeaderCommit: 0,
}
```

S1 收到后：

```text
term 合法
ChangeState(Follower)
reset electionTimer
日志匹配
Success = true
```

S2 同理。

### 11.5 周期性心跳维持 leader

之后每隔约 125ms，S0 的 `heartbeatTimer` 到期：

```go
BroadcastHeartbeat(true)
heartbeatTimer.Reset(StableHeartbeatTimeout())
```

S1、S2 不断收到合法 `AppendEntries`，不断：

```go
electionTimer.Reset(RandomizedElectionTimeout())
```

因此它们的 election timer 不会到期，也就不会发起新选举。

## 12. 三节点 leader 失联后的重新选举

如果 S0 宕机或被网络隔离：

```text
S1/S2 不再收到 S0 心跳
```

它们的 election timer 不再被 reset。假设 S1 先超时：

```text
S1: Follower -> Candidate
term: 1 -> 2
votedFor = 1
```

S1 向 S2 和 S0 发 RequestVote：

- S0 不可达，无回复。
- S2 可达，看到 `Term=2`，转 follower，若日志不落后则投票给 S1。

S1 获得：

```text
自己一票 + S2 一票 = 2 票
```

三节点多数派为 2，所以 S1 成为新 leader。

当旧 leader S0 恢复后，如果它收到 S1 的心跳：

```text
request.Term = 2 > S0.currentTerm = 1
```

S0 会执行：

```go
rf.currentTerm, rf.votedFor = request.Term, -1
rf.ChangeState(StateFollower)
rf.electionTimer.Reset(...)
```

旧 leader 被更高 term 压下去。

## 13. 一句话总结

选举靠 `electionTimer`：

```text
长时间没有合法 leader 消息
  -> electionTimer 到期
  -> follower/candidate 发起新 term 的 RequestVote
  -> 多数票后成为 leader
  -> 立即发心跳
```

心跳靠 `heartbeatTimer`：

```text
leader 周期性 BroadcastHeartbeat(true)
  -> 给 follower 发空 AppendEntries
  -> follower 收到合法心跳后 reset electionTimer
  -> follower 不会超时选举
  -> leader 地位被维持
```

心跳不是特殊包，它就是 `Entries=[]` 的 `AppendEntries`。因此它同时承担三件事：

```text
维持 leader 权威
检查日志一致性
传播 LeaderCommit
```

