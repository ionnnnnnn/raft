package raft

import (
	"6.5840/raftapi"
	"log"
	"math/rand"
	"time"
)

// Debugging
const Debug = false

func DPrintf(format string, a ...interface{}) {
	if Debug {
		log.Printf(format, a...)
	}
}

// 随机 ElectionTimeout
func RandomElectionTimeout() time.Duration {
	ms := 300 + rand.Int63()%100 // 300 ~ 400
	return time.Duration(ms) * time.Millisecond
}

// 随机 ElectionWait
func RandomElectionWait() time.Duration {
	ms := 200 //+ rand.Int63()%100 // 200
	return time.Duration(ms) * time.Millisecond
}

// 计算大多数
func (rf *Raft) Majority() int {
	return (len(rf.peers) + 1) / 2
}

// 创建 AppendEntriesArgs
func (rf *Raft) InitAppendArgs(server int) *AppendEntriesArgs {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	args := &AppendEntriesArgs{}
	args.Term = rf.currentTerm
	args.LeaderId = rf.me
	args.LeaderCommit = rf.commitedIndex
	args.PrevLogIndex = max(rf.nextIndex[server]-1, 0)
	args.PrevLogTerm = rf.log[args.PrevLogIndex].Term
	// 如果 leader 有新 entry 再携带，否则为 nil
	if len(rf.log)-1 < rf.nextIndex[server] {
		args.LogEntries = nil
	} else {
		args.LogEntries = rf.log[rf.nextIndex[server]:]
		rf.nextIndex[server]++
		//fmt.Printf("leader log: %v\n", rf.log)
		//fmt.Printf("send log : %v\n", args.LogEntries)
	}
	return args
}

// 创建 RequestVoteArgs
func (rf *Raft) InitRequestVoteArgs() *RequestVoteArgs {
	args := &RequestVoteArgs{}
	args.Term = rf.currentTerm
	args.CandidateId = rf.me
	args.LastLogIndex = rf.log[len(rf.log)-1].Index
	args.LastLogTerm = rf.log[len(rf.log)-1].Term
	return args
}

// 将 leader 的 committed index 更新至最大
func (rf *Raft) UpdateCommittedIndex() {
	if rf.role == Leader {
		rf.mu.Lock()
		defer rf.mu.Unlock()
		nextCommitedIndex := rf.commitedIndex + 1
		for {
			// 计数
			replicatedCnt := 0
			for i := 0; i < len(rf.peers); i++ {
				if i == rf.me || rf.matchIndex[i] >= nextCommitedIndex {
					replicatedCnt++
				}
			}
			if replicatedCnt >= rf.Majority() {
				// committed index 增加，继续检查
				rf.commitedIndex = nextCommitedIndex
				nextCommitedIndex++
			} else {
				// committed index 已最大，结束
				//fmt.Printf("lea%d cmt = %d %v\n", rf.me, rf.commitedIndex, rf.log[rf.commitedIndex])
				return
			}
		}
	}
}

// 新 committed entry 发送到 applyCh
func (rf *Raft) SendCommittedToChannel() {
	for {
		time.Sleep(100 * time.Millisecond)

		rf.mu.Lock()
		for rf.lastApplied < rf.commitedIndex {
			rf.lastApplied++
			applyMsg := raftapi.ApplyMsg{
				CommandValid: true,
				Command:      rf.log[rf.lastApplied].Command,
				CommandIndex: rf.lastApplied,
			}
			rf.applyCh <- applyMsg
			//fmt.Printf("发送 %d apply log %v\n", rf.me, rf.log[rf.lastApplied])
		}
		rf.mu.Unlock()

	}
}
