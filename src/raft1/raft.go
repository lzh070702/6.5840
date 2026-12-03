package raft

// The file ../raftapi/raftapi.go defines the interface that raft must
// expose to servers (or the tester), but see comments below for each
// of these functions for more details.
//
// In addition,  Make() creates a new raft peer that implements the
// raft interface.

import (
	"bytes"
	"math/rand"
	"sync"
	"time"

	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/raftapi"
	"6.5840/tester1"
)

const (
	Follower = iota
	Candidate
	Leader
)

const (
	heartbeatInterval  = 100 * time.Millisecond
	minElectionTimeout = 400
	maxElectionTimeout = 600
)

type LogEntry struct {
	Term    int
	Command interface{}
}

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *tester.Persister   // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]

	// Your data here (3A, 3B, 3C).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.

	state             int
	currentTerm       int
	votedFor          int
	votes             int
	electionTimeout   time.Duration
	lastHeartbeat     time.Time
	log               []LogEntry
	commitIndex       int
	lastApplied       int
	nextIndex         []int
	matchIndex        []int
	applyCh           chan raftapi.ApplyMsg
	applyMu           sync.Mutex
	lastIncludedIndex int
	lastIncludedTerm  int
	snapshot          []byte
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {

	var term int
	var isleader bool
	// Your code here (3A).
	rf.mu.Lock()
	defer rf.mu.Unlock()
	term = rf.currentTerm
	isleader = rf.state == Leader
	return term, isleader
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
	e.Encode(rf.currentTerm)
	e.Encode(rf.votedFor)
	e.Encode(rf.log)
	e.Encode(rf.lastIncludedIndex)
	rf.persister.Save(w.Bytes(), rf.snapshot)
}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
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
	var log []LogEntry
	var lastIncludedIndex int
	if d.Decode(&currentTerm) != nil ||
		d.Decode(&votedFor) != nil ||
		d.Decode(&log) != nil ||
		d.Decode(&lastIncludedIndex) != nil {
		return
	}
	rf.mu.Lock()
	defer rf.mu.Unlock()
	rf.currentTerm = currentTerm
	rf.votedFor = votedFor
	if len(log) > 0 {
		rf.log = log
	}
	rf.lastIncludedIndex = lastIncludedIndex
	rf.lastIncludedTerm = rf.log[0].Term
	rf.commitIndex = rf.lastIncludedIndex
	rf.lastApplied = rf.lastIncludedIndex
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

	rf.mu.Lock()
	defer rf.mu.Unlock()
	if index <= rf.lastIncludedIndex {
		return
	}
	if index > rf.commitIndex {
		return
	}
	if index > rf.lastLogIndexLocked() {
		return
	}
	term := rf.logTermLocked(index)
	newLog := make([]LogEntry, 1, 1+rf.lastLogIndexLocked()-index)
	newLog[0] = LogEntry{Term: term}
	if index < rf.lastLogIndexLocked() {
		newLog = append(newLog, rf.log[rf.logIndexLocked(index+1):]...)
	}
	rf.log = newLog
	rf.lastIncludedIndex = index
	rf.lastIncludedTerm = term
	if rf.lastApplied < index {
		rf.lastApplied = index
	}
	rf.snapshot = snapshot
	rf.persist()
}

func (rf *Raft) logIndexLocked(index int) int {
	return index - rf.lastIncludedIndex
}

func (rf *Raft) lastLogIndexLocked() int {
	return rf.lastIncludedIndex + len(rf.log) - 1
}

func (rf *Raft) logTermLocked(index int) int {
	return rf.log[rf.logIndexLocked(index)].Term
}

// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (3A, 3B).
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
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
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply.Term = rf.currentTerm
	reply.VoteGranted = false
	if args.Term < rf.currentTerm {
		return
	}
	changed := false
	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
		rf.state = Follower
		rf.lastHeartbeat = time.Now()
		changed = true
	}
	lastLogIndex := rf.lastLogIndexLocked()
	lastLogTerm := rf.logTermLocked(lastLogIndex)
	upToDate := args.LastLogTerm > lastLogTerm ||
		(args.LastLogTerm == lastLogTerm && args.LastLogIndex >= lastLogIndex)
	if upToDate && (rf.votedFor == -1 || rf.votedFor == args.CandidateId) {
		rf.votedFor = args.CandidateId
		rf.state = Follower
		rf.lastHeartbeat = time.Now()
		reply.VoteGranted = true
		changed = true
	}
	if changed {
		rf.persist()
	}
	reply.Term = rf.currentTerm
}

type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int
	Success bool
	XTerm   int
	XIndex  int
	XLen    int
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply.Term = rf.currentTerm
	reply.Success = false
	reply.XTerm = -1
	reply.XIndex = 0
	reply.XLen = rf.lastLogIndexLocked() + 1
	if args.Term < rf.currentTerm {
		return
	}
	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
		rf.persist()
	}
	rf.state = Follower
	rf.lastHeartbeat = time.Now()
	reply.Term = rf.currentTerm
	if args.PrevLogIndex < rf.lastIncludedIndex {
		reply.XTerm = -1
		reply.XLen = rf.lastIncludedIndex + 1
		return
	}
	if args.PrevLogIndex > rf.lastLogIndexLocked() {
		reply.XTerm = -1
		reply.XLen = rf.lastLogIndexLocked() + 1
		return
	}
	if rf.logTermLocked(args.PrevLogIndex) != args.PrevLogTerm {
		reply.XTerm = rf.logTermLocked(args.PrevLogIndex)
		reply.XLen = rf.lastLogIndexLocked() + 1
		i := args.PrevLogIndex
		for i > rf.lastIncludedIndex+1 && rf.logTermLocked(i-1) == reply.XTerm {
			i--
		}
		reply.XIndex = i
		return
	}
	logChanged := false
	for i, entry := range args.Entries {
		idx := args.PrevLogIndex + 1 + i
		j := rf.logIndexLocked(idx)
		if j < len(rf.log) {
			if rf.log[j].Term != entry.Term {
				rf.log = rf.log[:j]
				rf.log = append(rf.log, args.Entries[i:]...)
				logChanged = true
				break
			}
		} else {
			rf.log = append(rf.log, args.Entries[i:]...)
			logChanged = true
			break
		}
	}
	if logChanged {
		rf.persist()
	}
	lastNew := args.PrevLogIndex + len(args.Entries)
	if args.LeaderCommit > rf.commitIndex {
		newCommit := args.LeaderCommit
		if lastNew < newCommit {
			newCommit = lastNew
		}
		if newCommit > rf.commitIndex {
			rf.commitIndex = newCommit
		}
	}
	reply.Success = true
}

func (rf *Raft) sendAppendEntries(server int, term int) {
	rf.mu.Lock()
	if rf.state != Leader || rf.currentTerm != term {
		rf.mu.Unlock()
		return
	}
	if rf.nextIndex[server] <= rf.lastIncludedIndex {
		rf.mu.Unlock()
		rf.sendInstallSnapshot(server, term)
		return
	}
	if rf.nextIndex[server] > rf.lastLogIndexLocked()+1 {
		rf.nextIndex[server] = rf.lastLogIndexLocked() + 1
	}
	if rf.nextIndex[server] < 1 {
		rf.nextIndex[server] = 1
	}
	prevIndex := rf.nextIndex[server] - 1
	entries := make([]LogEntry, rf.lastLogIndexLocked()+1-rf.nextIndex[server])
	copy(entries, rf.log[rf.logIndexLocked(rf.nextIndex[server]):])
	args := &AppendEntriesArgs{
		Term:         term,
		LeaderId:     rf.me,
		PrevLogIndex: prevIndex,
		PrevLogTerm:  rf.logTermLocked(prevIndex),
		Entries:      entries,
		LeaderCommit: rf.commitIndex,
	}
	rf.mu.Unlock()
	reply := &AppendEntriesReply{}
	if !rf.peers[server].Call("Raft.AppendEntries", args, reply) {
		return
	}
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if reply.Term > rf.currentTerm {
		rf.currentTerm = reply.Term
		rf.votedFor = -1
		rf.state = Follower
		rf.lastHeartbeat = time.Now()
		rf.persist()
		return
	}
	if rf.state != Leader || rf.currentTerm != term {
		return
	}
	if reply.Success {
		match := args.PrevLogIndex + len(args.Entries)
		if match > rf.matchIndex[server] {
			rf.matchIndex[server] = match
		}
		if match+1 > rf.nextIndex[server] {
			rf.nextIndex[server] = match + 1
		}
		rf.updateCommitIndexLocked()
	} else {
		if reply.XTerm == -1 {
			rf.nextIndex[server] = reply.XLen
		} else {
			last := -1
			for i := args.PrevLogIndex; i > rf.lastIncludedIndex; i-- {
				if rf.logTermLocked(i) == reply.XTerm {
					last = i
					break
				}
				if rf.logTermLocked(i) < reply.XTerm {
					break
				}
			}
			if last >= 0 {
				rf.nextIndex[server] = last + 1
			} else {
				rf.nextIndex[server] = reply.XIndex
			}
		}
		if rf.nextIndex[server] < 1 {
			rf.nextIndex[server] = 1
		}
		if rf.nextIndex[server] > rf.lastLogIndexLocked()+1 {
			rf.nextIndex[server] = rf.lastLogIndexLocked() + 1
		}
		go rf.sendAppendEntries(server, term)
	}
}

type InstallSnapshotArgs struct {
	Term              int
	LeaderId          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              []byte
}

type InstallSnapshotReply struct {
	Term int
}

func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()
	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm {
		rf.mu.Unlock()
		return
	}
	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
		rf.persist()
	}
	rf.state = Follower
	rf.lastHeartbeat = time.Now()
	reply.Term = rf.currentTerm
	if args.LastIncludedIndex <= rf.commitIndex || args.LastIncludedIndex <= rf.lastIncludedIndex {
		rf.mu.Unlock()
		return
	}
	if args.LastIncludedIndex <= rf.lastLogIndexLocked() &&
		rf.logTermLocked(args.LastIncludedIndex) == args.LastIncludedTerm {
		newLog := make([]LogEntry, 1, 1+rf.lastLogIndexLocked()-args.LastIncludedIndex)
		newLog[0] = LogEntry{Term: args.LastIncludedTerm}
		if args.LastIncludedIndex < rf.lastLogIndexLocked() {
			newLog = append(newLog, rf.log[rf.logIndexLocked(args.LastIncludedIndex+1):]...)
		}
		rf.log = newLog
	} else {
		rf.log = []LogEntry{{Term: args.LastIncludedTerm}}
	}
	rf.lastIncludedIndex = args.LastIncludedIndex
	rf.lastIncludedTerm = args.LastIncludedTerm
	rf.commitIndex = args.LastIncludedIndex
	rf.lastApplied = args.LastIncludedIndex
	rf.snapshot = args.Data
	rf.persist()
	rf.mu.Unlock()
	rf.applyMu.Lock()
	rf.applyCh <- raftapi.ApplyMsg{
		SnapshotValid: true,
		Snapshot:      args.Data,
		SnapshotTerm:  args.LastIncludedTerm,
		SnapshotIndex: args.LastIncludedIndex,
	}
	rf.applyMu.Unlock()
}

func (rf *Raft) sendInstallSnapshot(server int, term int) {
	rf.mu.Lock()
	if rf.state != Leader || rf.currentTerm != term {
		rf.mu.Unlock()
		return
	}
	args := &InstallSnapshotArgs{
		Term:              term,
		LeaderId:          rf.me,
		LastIncludedIndex: rf.lastIncludedIndex,
		LastIncludedTerm:  rf.lastIncludedTerm,
		Data:              rf.snapshot,
	}
	rf.mu.Unlock()
	reply := &InstallSnapshotReply{}
	if !rf.peers[server].Call("Raft.InstallSnapshot", args, reply) {
		return
	}
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if reply.Term > rf.currentTerm {
		rf.currentTerm = reply.Term
		rf.votedFor = -1
		rf.state = Follower
		rf.lastHeartbeat = time.Now()
		rf.persist()
		return
	}
	if rf.state != Leader || rf.currentTerm != term {
		return
	}
	if args.LastIncludedIndex > rf.matchIndex[server] {
		rf.matchIndex[server] = args.LastIncludedIndex
	}
	if args.LastIncludedIndex+1 > rf.nextIndex[server] {
		rf.nextIndex[server] = args.LastIncludedIndex + 1
	}
	rf.updateCommitIndexLocked()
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
	return ok
}

func (rf *Raft) startElectionLocked() {
	rf.state = Candidate
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.votes = 1
	rf.lastHeartbeat = time.Now()
	rf.electionTimeout = time.Duration(minElectionTimeout+rand.Int63()%int64(maxElectionTimeout-minElectionTimeout)) * time.Millisecond
	rf.persist()
	args := &RequestVoteArgs{
		Term:         rf.currentTerm,
		CandidateId:  rf.me,
		LastLogIndex: rf.lastLogIndexLocked(),
		LastLogTerm:  rf.logTermLocked(rf.lastLogIndexLocked()),
	}
	for i := range rf.peers {
		if i != rf.me {
			go rf.requestVote(i, rf.currentTerm, args)
		}
	}
}

func (rf *Raft) requestVote(server int, term int, args *RequestVoteArgs) {
	reply := &RequestVoteReply{}
	if !rf.sendRequestVote(server, args, reply) {
		return
	}
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.currentTerm != term || rf.state != Candidate {
		return
	}
	if reply.Term > rf.currentTerm {
		rf.currentTerm = reply.Term
		rf.votedFor = -1
		rf.state = Follower
		rf.lastHeartbeat = time.Now()
		rf.persist()
		return
	}
	if reply.VoteGranted {
		rf.votes++
		if rf.votes*2 > len(rf.peers) {
			rf.state = Leader
			for i := range rf.peers {
				rf.nextIndex[i] = rf.lastLogIndexLocked() + 1
				rf.matchIndex[i] = 0
			}
			rf.matchIndex[rf.me] = rf.lastLogIndexLocked()
			rf.nextIndex[rf.me] = rf.lastLogIndexLocked() + 1
			for i := range rf.peers {
				if i != rf.me {
					go rf.sendAppendEntries(i, rf.currentTerm)
				}
			}
		}
	}
}

func (rf *Raft) updateCommitIndexLocked() {
	for i := rf.lastLogIndexLocked(); i > rf.commitIndex; i-- {
		if rf.logTermLocked(i) != rf.currentTerm {
			continue
		}
		count := 1
		for p := range rf.peers {
			if p != rf.me && rf.matchIndex[p] >= i {
				count++
			}
		}
		if count*2 > len(rf.peers) {
			rf.commitIndex = i
			return
		}
	}
}

func (rf *Raft) applyLoop() {
	for {
		rf.applyMu.Lock()
		rf.mu.Lock()
		if rf.lastApplied < rf.lastIncludedIndex {
			rf.lastApplied = rf.lastIncludedIndex
		}
		if rf.lastApplied < rf.commitIndex {
			msgs := make([]raftapi.ApplyMsg, 0, rf.commitIndex-rf.lastApplied)
			for rf.lastApplied < rf.commitIndex {
				rf.lastApplied++
				entry := rf.log[rf.logIndexLocked(rf.lastApplied)]
				msgs = append(msgs, raftapi.ApplyMsg{
					CommandValid: true,
					Command:      entry.Command,
					CommandIndex: rf.lastApplied,
				})
			}
			rf.mu.Unlock()
			for _, m := range msgs {
				rf.applyCh <- m
			}
			rf.applyMu.Unlock()
		} else {
			rf.mu.Unlock()
			rf.applyMu.Unlock()
			time.Sleep(10 * time.Millisecond)
		}
	}
}

func (rf *Raft) heartbeatLoop() {
	for {
		time.Sleep(heartbeatInterval)
		rf.mu.Lock()
		if rf.state != Leader {
			rf.mu.Unlock()
			continue
		}
		term := rf.currentTerm
		rf.mu.Unlock()
		for i := range rf.peers {
			if i != rf.me {
				go rf.sendAppendEntries(i, term)
			}
		}
	}
}

// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	rf.mu.Lock()
	if rf.state != Leader {
		term := rf.currentTerm
		rf.mu.Unlock()
		return -1, term, false
	}
	rf.log = append(rf.log, LogEntry{Term: rf.currentTerm, Command: command})
	index := rf.lastLogIndexLocked()
	term := rf.currentTerm
	rf.matchIndex[rf.me] = index
	rf.nextIndex[rf.me] = index + 1
	rf.persist()
	rf.mu.Unlock()
	for i := range rf.peers {
		if i != rf.me {
			go rf.sendAppendEntries(i, term)
		}
	}
	return index, term, true
}

func (rf *Raft) ticker() {
	for true {

		// Your code here (3A)
		// Check if a leader election should be started.
		rf.mu.Lock()
		if rf.state != Leader && time.Since(rf.lastHeartbeat) >= rf.electionTimeout {
			rf.startElectionLocked()
		}
		rf.mu.Unlock()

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
	rf.state = Follower
	rf.currentTerm = 0
	rf.votedFor = -1
	rf.votes = 0
	rf.electionTimeout = time.Duration(minElectionTimeout+rand.Int63()%int64(maxElectionTimeout-minElectionTimeout)) * time.Millisecond
	rf.lastHeartbeat = time.Now()
	rf.log = []LogEntry{{Term: 0}}
	rf.commitIndex = 0
	rf.lastApplied = 0
	rf.nextIndex = make([]int, len(peers))
	rf.matchIndex = make([]int, len(peers))
	rf.applyCh = applyCh

	// initialize from state persisted before a crash
	rf.snapshot = persister.ReadSnapshot()
	rf.readPersist(persister.ReadRaftState())

	// start ticker goroutine to start elections
	go rf.ticker()
	go rf.heartbeatLoop()
	go rf.applyLoop()

	return rf
}
