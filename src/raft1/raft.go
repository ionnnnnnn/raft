package raft

// The file raftapi/raft.go defines the interface that raft must
// expose to servers (or the tester), but see comments below for each
// of these functions for more details.
//
// Make() creates a new raft peer that implements the raft interface.

import (
	"6.5840/labgob"
	"bytes"
	"fmt"

	//	"bytes"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	//	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/raftapi"
	"6.5840/tester1"
)

const (
	Leader    = "Leader"
	Candidate = "Candidate"
	Follower  = "Follower"
	null      = -1
)

type LogEntry struct {
	Index   int
	Term    int
	Command interface{}
}

type Snapshot struct {
	LastIncludedIndex int
	LastIncludedTerm  int
}

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *tester.Persister   // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]
	dead      int32               // set by Kill()

	// Your data here (3A, 3B, 3C).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.

	// 3A
	lastHeartBeatTime time.Time
	currentTerm       int
	votedFor          int
	role              string // follower candidate leader
	voteGrantedCnt    int

	// 3B
	applyCh       chan raftapi.ApplyMsg
	log           []LogEntry // index 从1开始
	commitedIndex int        // index of highest entry known to be committed (initialized to 0)
	lastApplied   int        // index of highest entry applied (initialized to 0, increases monotonically)
	// for leader
	nextIndex  []int // index of the next entry to send to that server (initialized to leader last log index + 1)
	matchIndex []int // index of highest entry known to be replicated on server

	// 3D
	snapshot Snapshot
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	// Your code here (3A).
	return rf.currentTerm, rf.role == Leader
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
// before you've implemented snapshots, you should pass nil as the
// second argument to persister.Save().
// after you've implemented snapshots, pass the current snapshot
// (or nil if there's not yet a snapshot).
func (rf *Raft) persist() {
	// Your code here (3C).
	// Example:
	// w := new(bytes.Buffer)
	// e := labgob.NewEncoder(w)
	// e.Encode(rf.xxx)
	// e.Encode(rf.yyy)
	// raftstate := w.Bytes()
	// rf.persister.Save(raftstate, nil)
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	if e.Encode(rf.currentTerm) == nil && e.Encode(rf.votedFor) == nil &&
		e.Encode(rf.log) == nil && e.Encode(rf.snapshot) == nil {
		raftState := w.Bytes()
		rf.persister.Save(raftState, nil)
		//fmt.Printf("[Persist]: ser %v, Persist %v %v %v\n", rf.me, rf.currentTerm, rf.votedFor, rf.log)
	} else {
		fmt.Printf("per err\n")
	}
}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if data == nil || len(data) < 1 { // bootstrap without any state?
		return
	}
	// Your code here (3C).
	// Example:
	// r := bytes.NewBuffer(data)
	// d := labgob.NewDecoder(r)
	// var xxx
	// var yyy
	// if d.Decode(&xxx) != nil ||
	//    d.Decode(&yyy) != nil {
	//   error...
	// } else {
	//   rf.xxx = xxx
	//   rf.yyy = yyy
	// }
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	var currentTerm int
	var votedFor int
	var logs []LogEntry
	var snapshot Snapshot
	if d.Decode(&currentTerm) != nil ||
		d.Decode(&votedFor) != nil || d.Decode(&logs) != nil || d.Decode(&snapshot) != nil {
		fmt.Printf("read err\n")
	} else {
		//logger.Printf("[ReadPersist]: Raft %v Raft bytes %v", rf.me, rf.persister.ReadRaftState())
		fmt.Printf("[ReadPersist]: ser %v, Persist %v %v %v\n", rf.me, currentTerm, votedFor, logs)
		rf.currentTerm = currentTerm
		rf.votedFor = votedFor
		rf.log = logs
		//rf.snapshot = snapshot
		//if snapshot.LastIncludedIndex > 0 {
		//	rf.lastApplied = rf.snapshot.LastIncludedIndex
		//}
	}
}

// how many bytes in Raft's persisted log?
func (rf *Raft) PersistBytes() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.persister.RaftStateSize()
}

// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// Your code here (3D).

}

// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (3A, 3B).
	Term        int
	CandidateId int

	LastLogIndex int // index of candidate’s last log entry (§5.4)
	LastLogTerm  int // term of candidate’s last log entry (§5.4)
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (3A).
	Term        int
	VoteGranted bool
}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (3A, 3B).
	//fmt.Printf("request : %d to %d\n", args.CandidateId, rf.me)
	rf.mu.Lock()
	defer rf.persist()
	defer rf.mu.Unlock()
	if args.Term > rf.currentTerm {
		// request term 更大
		if args.LastLogTerm > rf.log[len(rf.log)-1].Term ||
			(args.LastLogTerm == rf.log[len(rf.log)-1].Term && args.LastLogIndex >= len(rf.log)-1) {
			// 根据5.4.1限制，可投票
			rf.EndElection(args.Term)
			rf.votedFor = args.CandidateId
			reply.VoteGranted = true
			reply.Term = rf.currentTerm
			//fmt.Printf("can%d term %d , voter term %d\n", args.CandidateId, args.Term, rf.currentTerm)
			//fmt.Printf("can%d idx %d , voter idx %d\n", args.CandidateId, args.LastLogIndex, len(rf.log)-1)
		} else {
			// 根据5.4.1限制，不投票
			reply.VoteGranted = false
			rf.EndElection(args.Term)
			go rf.StartElection()
			return
		}
	} else if args.Term < rf.currentTerm {
		// request term 过期，不投票
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
	} else {
		// term 相同
		reply.Term = rf.currentTerm
		if rf.votedFor == null &&
			(args.LastLogTerm > rf.log[len(rf.log)-1].Term ||
				(args.LastLogTerm == rf.log[len(rf.log)-1].Term && args.LastLogIndex >= len(rf.log)-1)) {
			// 投票
			//fmt.Printf("can%d term %d , voter term %d\n", args.CandidateId, args.Term, rf.currentTerm)
			//fmt.Printf("can%d idx %d , voter idx %d\n", args.CandidateId, args.LastLogIndex, len(rf.log)-1)
			rf.votedFor = args.CandidateId
			reply.VoteGranted = true
		} else {
			// 不投票
			reply.VoteGranted = false
		}
	}
}

// example code to send a RequestVote RPC to a server.
// server is the index of the target server in rf.peers[].
// expects RPC arguments in args.
// fills in *reply with RPC reply, so caller should
// pass &reply.
// the types of the args and reply passed to Call() must be
// the same as the types of the arguments declared in the
// handler function (including whether they are pointers).
//
// The labrpc package simulates a lossy network, in which servers
// may be unreachable, and in which requests and replies may be lost.
// Call() sends a request and waits for a reply. If a reply arrives
// within a timeout interval, Call() returns true; otherwise
// Call() returns false. Thus Call() may not return for a while.
// A false return can be caused by a dead server, a live server that
// can't be reached, a lost request, or a lost reply.
//
// Call() is guaranteed to return (perhaps after a delay) *except* if the
// handler function on the server side does not return.  Thus there
// is no need to implement your own timeouts around Call().
//
// look at the comments in ../labrpc/labrpc.go for more details.
//
// if you're having trouble getting RPC to work, check that you've
// capitalized all field names in structs passed over RPC, and
// that the caller passes the address of the reply struct with &, not
// the struct itself.
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	if !ok {
		return ok
	}
	rf.mu.Lock()
	defer rf.mu.Unlock()
	// 被回复更新 term
	if reply.Term > rf.currentTerm {
		rf.EndElection(reply.Term)
		return ok
	}

	// 被投票
	if reply.VoteGranted {
		rf.voteGrantedCnt++
		//fmt.Printf("%d vote for %d in term %d\n", server, rf.me, rf.currentTerm)
		// 判断是否赢得选举
		if rf.role == Candidate && rf.voteGrantedCnt >= rf.Majority() {
			rf.mu.Unlock()
			rf.WinElection()
			rf.mu.Lock()
		}
	}
	return ok
}

// 用于心跳和 append log entries
type AppendEntriesArgs struct {
	Term     int
	LeaderId int
	// 3B
	LogEntries   []LogEntry // (empty for heartbeat; may send more than one for efficiency)
	PrevLogIndex int        // index of log entry immediately preceding new ones
	PrevLogTerm  int        // term of prevLogIndex entry
	LeaderCommit int        // leader’s commitIndex
}

type AppendEntriesReply struct {
	Term    int
	Success bool

	// 3C
	XTerm  int
	XIndex int
	XLen   int
}

// append entries handler
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	// Your code here (3A, 3B).
	rf.mu.Lock()
	defer rf.persist()
	defer rf.mu.Unlock()
	// 心跳 term 更大 / 相等
	if rf.currentTerm <= args.Term {
		rf.EndElection(args.Term)
		rf.role = Follower
		rf.lastHeartBeatTime = time.Now()

		// 处理 log Entries
		reply.Success = true
		if args.LogEntries != nil && len(args.LogEntries) > 0 {
			// 确定添加前的一致性和添加位置
			if args.PrevLogIndex == 0 ||
				(len(rf.log) > args.PrevLogIndex && args.PrevLogTerm == rf.log[args.PrevLogIndex].Term) { // prev entry 的 index 和 term 均相等
				// success
				// 去除 follower log 应该被覆盖的部分
				rf.log = rf.log[:args.PrevLogIndex+1]
				// 执行 append
				for _, entry := range args.LogEntries {
					rf.log = append(rf.log, entry)
				}
			} else {
				// fail
				reply.Success = false
				// 去除 follower 不一致 log
				if len(rf.log) > args.PrevLogIndex {
					rf.log = rf.log[:args.PrevLogIndex]
				}
			}
			//fmt.Printf("%d after rpc %v is %v\n", rf.me, args.LogEntries, rf.log)
		}
		reply.XLen = len(rf.log)

		// 更新 follower committed index
		if args.LeaderCommit > rf.commitedIndex &&
			len(rf.log) > args.LeaderCommit && rf.log[args.LeaderCommit].Term == args.Term {
			rf.commitedIndex = min(args.LeaderCommit, len(rf.log)-1)
			//fmt.Printf("%d cmt %d\n", rf.me, rf.commitedIndex)
		}
	}

	reply.Term = rf.currentTerm
}

// send append entries
func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	ok := rf.peers[server].Call("Raft.AppendEntries", args, reply)
	if ok {
		rf.mu.Lock()
		rf.lastHeartBeatTime = time.Now()
		// 自己 term 过期
		if reply.Term > rf.currentTerm {
			rf.EndElection(reply.Term)
		}
		// 3C 根据 XLen 更改 nextIndex
		if reply.XLen < len(rf.log) {
			rf.nextIndex[server] = reply.XLen
		}

		// 如果有 entries 内容，处理 reply
		if args.LogEntries != nil {
			//fmt.Printf("%d 发送 to %d %v\n", rf.me, server, args.LogEntries)
			if reply.Success {
				// 复制成功
				//rf.nextIndex[server] = args.LogEntries[len(args.LogEntries)-1].Index + 1
				rf.matchIndex[server] = args.LogEntries[len(args.LogEntries)-1].Index
				//fmt.Printf("leader%d log: %v\n", rf.me, rf.log)
			} else {
				// 复制失败
				rf.nextIndex[server] -= 2
			}
		}
		rf.mu.Unlock()
	} else {
		//fmt.Printf("append entries rpc failed\n")
	}
	return ok
}

// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election. even if the Raft instance has been killed,
// this function should return gracefully.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	// Your code here (3B).
	rf.mu.Lock()
	defer rf.mu.Unlock()
	isLeader := rf.role == Leader
	index := len(rf.log)
	term := rf.currentTerm
	if isLeader {
		// 存 entry
		curEntry := LogEntry{}
		curEntry.Index = index
		curEntry.Term = rf.currentTerm
		curEntry.Command = command
		rf.log = append(rf.log, curEntry)

		rf.persist()
	}
	return index, term, isLeader
}

// the tester doesn't halt goroutines created by Raft after each test,
// but it does call the Kill() method. your code can use killed() to
// check whether Kill() has been called. the use of atomic avoids the
// need for a lock.
//
// the issue is that long-running goroutines use memory and may chew
// up CPU time, perhaps causing later tests to fail and generating
// confusing debug output. any goroutine with a long-running loop
// should call killed() to check whether it should stop.
func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
	// Your code here, if desired.
}

func (rf *Raft) killed() bool {
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
}

func (rf *Raft) ticker() {
	for rf.killed() == false {

		// Your code here (3A)
		// Check if a leader election should be started.
		if time.Now().Sub(rf.lastHeartBeatTime) > RandomElectionTimeout() {
			if rf.role == Follower {
				// 心跳超时且是 follower
				rf.StartElection()
			}
		}

		// leader 断网
		if time.Now().Sub(rf.lastHeartBeatTime) > RandomElectionTimeout() {
			rf.mu.Lock()
			if rf.role == Leader {
				rf.role = Follower
			}
			rf.mu.Unlock()
		}

		// pause for a random amount of time between 50 and 350
		// milliseconds.
		ms := 50 + (rand.Int63() % 300)
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
}

// the service or tester wants to create a Raft server. the ports
// of all the Raft servers (including this one) are in peers[]. this
// server's port is peers[me]. all the servers' peers[] arrays
// have the same order. persister is a place for this server to
// save its persistent state, and also initially holds the most
// recent saved state, if any. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(peers []*labrpc.ClientEnd, me int,
	persister *tester.Persister, applyCh chan raftapi.ApplyMsg) raftapi.Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me

	// Your initialization code here (3A, 3B, 3C).
	// 3A
	rf.role = Follower
	rf.currentTerm = 0
	rf.votedFor = null
	rf.mu = sync.Mutex{}
	rf.lastHeartBeatTime = time.Now()

	// 3B
	rf.applyCh = applyCh
	rf.log = make([]LogEntry, 0)
	rf.log = append(rf.log, LogEntry{})
	rf.commitedIndex = 0
	rf.lastApplied = 0
	// for leader
	rf.nextIndex = make([]int, len(rf.peers))
	rf.matchIndex = make([]int, len(rf.peers))

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())

	// start ticker goroutine to start elections
	go rf.ticker()

	// 发送至 channel
	go rf.SendCommittedToChannel()

	return rf
}

// 选举
func (rf *Raft) StartElection() {
	if rf.killed() {
		return
	}

	rf.mu.Lock()
	rf.currentTerm++
	rf.role = Candidate
	rf.votedFor = rf.me
	rf.voteGrantedCnt = 1
	rf.mu.Unlock()
	//fmt.Printf("%d start election , term %d.\n", rf.me, rf.currentTerm)

	// 广播 request vote
	for i := 0; i < len(rf.peers); i++ {
		if i == rf.me {
			continue
		}
		args := rf.InitRequestVoteArgs()
		reply := &RequestVoteReply{}
		go rf.sendRequestVote(i, args, reply)
	}

	time.Sleep(RandomElectionWait())

	// another server establishes itself as leader
	if rf.role == Follower {
		rf.mu.Lock()
		rf.EndElection(rf.currentTerm)
		rf.votedFor = 999 // 防止其他server再发起选举时再投票
		rf.mu.Unlock()
		return
	}

	// a period of time goes by with no winner
	if rf.role == Candidate {
		rf.mu.Lock()
		rf.EndElection(rf.currentTerm)
		//fmt.Printf("选举无结果：term %d , no leader, by %d\n", rf.currentTerm, rf.me)
		rf.mu.Unlock()
		rf.StartElection()
	}
}

// 选举结束
func (rf *Raft) EndElection(newTerm int) {
	rf.currentTerm = newTerm
	rf.role = Follower
	rf.votedFor = null
	rf.voteGrantedCnt = 0
}

// 当选 leader
func (rf *Raft) WinElection() {
	//fmt.Printf("选举成功：term %d , leader is %d\n", rf.currentTerm, rf.me)
	rf.role = Leader
	rf.votedFor = null
	rf.voteGrantedCnt = 0
	// 3B
	rf.matchIndex = make([]int, len(rf.peers))
	rf.nextIndex = make([]int, len(rf.peers))
	for i := 0; i < len(rf.peers); i++ {
		rf.matchIndex[i] = 0
		rf.nextIndex[i] = len(rf.log)
	}

	go rf.BroadcastHeartBeat()
	return
}

// 广播心跳
func (rf *Raft) BroadcastHeartBeat() {
	for rf.killed() == false && rf.role == Leader {
		for i := 0; i < len(rf.peers); i++ {
			if i != rf.me {
				args := rf.InitAppendArgs(i)
				reply := &AppendEntriesReply{}
				go rf.sendAppendEntries(i, args, reply)
			}
		}
		time.Sleep(100 * time.Millisecond)

		// 更新 leader committed index
		rf.UpdateCommittedIndex()
	}
}
