package main

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}

// Command represents a deterministic key-value operation replicated by Raft.
type Command struct {
	Op    string // "PUT" or "DEL"
	Key   string
	Value string
}

func (c Command) String() string {
	if c.Op == "DEL" {
		return fmt.Sprintf("DEL(%s)", c.Key)
	}
	return fmt.Sprintf("%s(%s=%s)", c.Op, c.Key, c.Value)
}

type LogEntry struct {
	Index   int
	Term    int
	Command Command
}

type ApplyMsg struct {
	CommandValid bool
	Command      Command
	CommandIndex int
	CommandTerm  int

	SnapshotValid bool
	Snapshot      []byte
	SnapshotTerm  int
	SnapshotIndex int
}

type PersistentState struct {
	CurrentTerm       int
	VotedFor          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Log               []LogEntry
}

// Persister simulates crash-resilient non-volatile storage for a Raft node.
type Persister struct {
	mu        sync.Mutex
	raftState []byte
	snapshot  []byte
}

func NewPersister() *Persister {
	return &Persister{}
}

func (p *Persister) Save(raftState []byte, snapshot []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.raftState = cloneBytes(raftState)
	if snapshot != nil {
		p.snapshot = cloneBytes(snapshot)
	}
}

func (p *Persister) SaveRaftState(raftState []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.raftState = cloneBytes(raftState)
}

func (p *Persister) ReadRaftState() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return cloneBytes(p.raftState)
}

func (p *Persister) ReadSnapshot() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return cloneBytes(p.snapshot)
}

func (p *Persister) RaftStateSize() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.raftState)
}

func (p *Persister) SnapshotSize() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.snapshot)
}

func cloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

type PreVoteArgs struct {
	NextTerm     int
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int
}

type PreVoteReply struct {
	Term        int
	VoteGranted bool
}

type RequestVoteArgs struct {
	Term         int
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term         int
	LeaderID     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term          int
	Success       bool
	ConflictTerm  int // Term of conflicting entry, or -1 if follower log is too short or compacted
	ConflictIndex int // First index of ConflictTerm, or next expected index
}

type InstallSnapshotArgs struct {
	Term              int
	LeaderID          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              []byte
}

type InstallSnapshotReply struct {
	Term int
}

type NetworkStats struct {
	PreVoteSent         int64
	RequestVoteSent     int64
	AppendEntriesSent   int64
	InstallSnapshotSent int64
	Dropped             int64
	Delivered           int64
}

type SimNetwork struct {
	mu           sync.RWMutex
	nodes        map[int]*Raft
	connected    map[int]map[int]bool // directed link: connected[from][to]
	dropRate     float64
	minDelay     time.Duration
	maxDelay     time.Duration
	rng          *rand.Rand
	rngMu        sync.Mutex
	stats        NetworkStats
	onBecomeLead func(term, leaderID int)
}

func NewSimNetwork(numNodes int, seed int64) *SimNetwork {
	net := &SimNetwork{
		nodes:     make(map[int]*Raft, numNodes),
		connected: make(map[int]map[int]bool, numNodes),
		minDelay:  1 * time.Millisecond,
		maxDelay:  4 * time.Millisecond,
		rng:       rand.New(rand.NewSource(seed)),
	}
	for i := 0; i < numNodes; i++ {
		net.connected[i] = make(map[int]bool, numNodes)
		for j := 0; j < numNodes; j++ {
			net.connected[i][j] = true
		}
	}
	return net
}

func (n *SimNetwork) Register(id int, rf *Raft) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.nodes[id] = rf
}

func (n *SimNetwork) Unregister(id int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.nodes, id)
}

func (n *SimNetwork) SetDropRate(rate float64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.dropRate = rate
}

func (n *SimNetwork) SetDelay(minD, maxD time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.minDelay = minD
	n.maxDelay = maxD
}

// Partition splits the cluster into mutually isolated groups.
func (n *SimNetwork) Partition(groups ...[]int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	groupOf := make(map[int]int)
	for gIdx, g := range groups {
		for _, id := range g {
			groupOf[id] = gIdx
		}
	}
	for i := range n.connected {
		for j := range n.connected[i] {
			gi, oki := groupOf[i]
			gj, okj := groupOf[j]
			n.connected[i][j] = (oki && okj && gi == gj)
		}
	}
}

// SetLink configures a directed link from -> to (supports asymmetric partitions/heals).
func (n *SimNetwork) SetLink(from, to int, up bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.connected[from] != nil {
		n.connected[from][to] = up
	}
}

// HealAll restores full bidirectional connectivity among all nodes.
func (n *SimNetwork) HealAll() {
	n.mu.Lock()
	defer n.mu.Unlock()
	for i := range n.connected {
		for j := range n.connected[i] {
			n.connected[i][j] = true
		}
	}
}

func (n *SimNetwork) DisconnectNode(id int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for peer := range n.connected {
		if peer == id {
			continue
		}
		n.connected[id][peer] = false
		n.connected[peer][id] = false
	}
}

func (n *SimNetwork) ReconnectNode(id int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for peer := range n.connected {
		n.connected[id][peer] = true
		n.connected[peer][id] = true
	}
}

func (n *SimNetwork) Stats() NetworkStats {
	return NetworkStats{
		PreVoteSent:         atomic.LoadInt64(&n.stats.PreVoteSent),
		RequestVoteSent:     atomic.LoadInt64(&n.stats.RequestVoteSent),
		AppendEntriesSent:   atomic.LoadInt64(&n.stats.AppendEntriesSent),
		InstallSnapshotSent: atomic.LoadInt64(&n.stats.InstallSnapshotSent),
		Dropped:             atomic.LoadInt64(&n.stats.Dropped),
		Delivered:           atomic.LoadInt64(&n.stats.Delivered),
	}
}

func (n *SimNetwork) randomDelay() time.Duration {
	n.mu.RLock()
	minD, maxD := n.minDelay, n.maxDelay
	n.mu.RUnlock()
	if maxD <= minD {
		return minD
	}
	n.rngMu.Lock()
	delta := n.rng.Int63n(int64(maxD - minD))
	n.rngMu.Unlock()
	return minD + time.Duration(delta)
}

func (n *SimNetwork) shouldDrop() bool {
	n.mu.RLock()
	rate := n.dropRate
	n.mu.RUnlock()
	if rate <= 0 {
		return false
	}
	n.rngMu.Lock()
	v := n.rng.Float64()
	n.rngMu.Unlock()
	return v < rate
}

func (n *SimNetwork) canTransmit(from, to int) (*Raft, bool) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if !n.connected[from][to] {
		return nil, false
	}
	target, ok := n.nodes[to]
	if !ok || target.Killed() {
		return nil, false
	}
	return target, true
}

func (n *SimNetwork) CallPreVote(from, to int, args *PreVoteArgs, reply *PreVoteReply) bool {
	atomic.AddInt64(&n.stats.PreVoteSent, 1)
	if n.shouldDrop() {
		atomic.AddInt64(&n.stats.Dropped, 1)
		time.Sleep(n.randomDelay())
		return false
	}
	time.Sleep(n.randomDelay())
	target, ok := n.canTransmit(from, to)
	if !ok {
		atomic.AddInt64(&n.stats.Dropped, 1)
		return false
	}
	argsCopy := *args
	var replyCopy PreVoteReply
	target.PreVote(&argsCopy, &replyCopy)

	time.Sleep(n.randomDelay())
	if n.shouldDrop() {
		atomic.AddInt64(&n.stats.Dropped, 1)
		return false
	}
	n.mu.RLock()
	revOK := n.connected[to][from]
	sender, senderOK := n.nodes[from]
	n.mu.RUnlock()
	if !revOK || !senderOK || sender.Killed() {
		atomic.AddInt64(&n.stats.Dropped, 1)
		return false
	}
	*reply = replyCopy
	atomic.AddInt64(&n.stats.Delivered, 1)
	return true
}

func (n *SimNetwork) CallRequestVote(from, to int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	atomic.AddInt64(&n.stats.RequestVoteSent, 1)
	if n.shouldDrop() {
		atomic.AddInt64(&n.stats.Dropped, 1)
		time.Sleep(n.randomDelay())
		return false
	}
	time.Sleep(n.randomDelay())
	target, ok := n.canTransmit(from, to)
	if !ok {
		atomic.AddInt64(&n.stats.Dropped, 1)
		return false
	}
	// Deep-copy args to simulate wire serialization.
	argsCopy := *args
	var replyCopy RequestVoteReply
	target.RequestVote(&argsCopy, &replyCopy)

	// Return path can also drop or partition.
	time.Sleep(n.randomDelay())
	if n.shouldDrop() {
		atomic.AddInt64(&n.stats.Dropped, 1)
		return false
	}
	n.mu.RLock()
	revOK := n.connected[to][from]
	sender, senderOK := n.nodes[from]
	n.mu.RUnlock()
	if !revOK || !senderOK || sender.Killed() {
		atomic.AddInt64(&n.stats.Dropped, 1)
		return false
	}
	*reply = replyCopy
	atomic.AddInt64(&n.stats.Delivered, 1)
	return true
}

func (n *SimNetwork) CallAppendEntries(from, to int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	atomic.AddInt64(&n.stats.AppendEntriesSent, 1)
	if n.shouldDrop() {
		atomic.AddInt64(&n.stats.Dropped, 1)
		time.Sleep(n.randomDelay())
		return false
	}
	time.Sleep(n.randomDelay())
	target, ok := n.canTransmit(from, to)
	if !ok {
		atomic.AddInt64(&n.stats.Dropped, 1)
		return false
	}
	argsCopy := *args
	if len(args.Entries) > 0 {
		argsCopy.Entries = make([]LogEntry, len(args.Entries))
		copy(argsCopy.Entries, args.Entries)
	}
	var replyCopy AppendEntriesReply
	target.AppendEntries(&argsCopy, &replyCopy)

	time.Sleep(n.randomDelay())
	if n.shouldDrop() {
		atomic.AddInt64(&n.stats.Dropped, 1)
		return false
	}
	n.mu.RLock()
	revOK := n.connected[to][from]
	sender, senderOK := n.nodes[from]
	n.mu.RUnlock()
	if !revOK || !senderOK || sender.Killed() {
		atomic.AddInt64(&n.stats.Dropped, 1)
		return false
	}
	*reply = replyCopy
	atomic.AddInt64(&n.stats.Delivered, 1)
	return true
}

func (n *SimNetwork) CallInstallSnapshot(from, to int, args *InstallSnapshotArgs, reply *InstallSnapshotReply) bool {
	atomic.AddInt64(&n.stats.InstallSnapshotSent, 1)
	if n.shouldDrop() {
		atomic.AddInt64(&n.stats.Dropped, 1)
		time.Sleep(n.randomDelay())
		return false
	}
	time.Sleep(n.randomDelay())
	target, ok := n.canTransmit(from, to)
	if !ok {
		atomic.AddInt64(&n.stats.Dropped, 1)
		return false
	}
	argsCopy := *args
	argsCopy.Data = cloneBytes(args.Data)
	var replyCopy InstallSnapshotReply
	target.InstallSnapshot(&argsCopy, &replyCopy)

	time.Sleep(n.randomDelay())
	if n.shouldDrop() {
		atomic.AddInt64(&n.stats.Dropped, 1)
		return false
	}
	n.mu.RLock()
	revOK := n.connected[to][from]
	sender, senderOK := n.nodes[from]
	n.mu.RUnlock()
	if !revOK || !senderOK || sender.Killed() {
		atomic.AddInt64(&n.stats.Dropped, 1)
		return false
	}
	*reply = replyCopy
	atomic.AddInt64(&n.stats.Delivered, 1)
	return true
}

const (
	heartbeatInterval  = 35 * time.Millisecond
	leaderLeaseTimeout = 110 * time.Millisecond
	electionTimeoutMin = 140 * time.Millisecond
	electionTimeoutMax = 280 * time.Millisecond
)

type Raft struct {
	mu        sync.Mutex
	me        int
	peers     []int
	net       *SimNetwork
	persister *Persister
	dead      int32

	// Persistent state on all servers
	currentTerm       int
	votedFor          int
	lastIncludedIndex int
	lastIncludedTerm  int
	log               []LogEntry // log[0] is dummy entry at (lastIncludedIndex, lastIncludedTerm)

	// Volatile state on all servers
	role              Role
	leaderID          int
	commitIndex       int
	lastApplied       int
	electionDeadline  time.Time
	lastLeaderContact time.Time

	// Volatile state on leaders (reinitialized after election)
	nextIndex  []int
	matchIndex []int

	// Pending snapshot to deliver in order via applier goroutine
	pendingSnapshot  []byte
	pendingSnapIndex int
	pendingSnapTerm  int

	applyCh   chan ApplyMsg
	applyCond *sync.Cond
	readCond  *sync.Cond
	rng       *rand.Rand
	wg        sync.WaitGroup
}

func MakeRaft(me int, peers []int, net *SimNetwork, persister *Persister, applyCh chan ApplyMsg, seed int64) *Raft {
	rf := &Raft{
		me:         me,
		peers:      peers,
		net:        net,
		persister:  persister,
		votedFor:   -1,
		role:       Follower,
		leaderID:   -1,
		log:        []LogEntry{{Index: 0, Term: 0}},
		nextIndex:  make([]int, len(peers)),
		matchIndex: make([]int, len(peers)),
		applyCh:    applyCh,
		rng:        rand.New(rand.NewSource(seed)),
	}
	rf.applyCond = sync.NewCond(&rf.mu)
	rf.readCond = sync.NewCond(&rf.mu)

	rf.readPersist(persister.ReadRaftState())
	if rf.lastIncludedIndex > 0 {
		snap := persister.ReadSnapshot()
		if len(snap) > 0 {
			rf.commitIndex = rf.lastIncludedIndex
			rf.pendingSnapshot = snap
			rf.pendingSnapIndex = rf.lastIncludedIndex
			rf.pendingSnapTerm = rf.lastIncludedTerm
		}
	}
	rf.resetElectionTimerLocked()

	net.Register(me, rf)

	rf.wg.Add(2)
	go rf.ticker()
	go rf.applier()

	rf.mu.Lock()
	if rf.pendingSnapshot != nil {
		rf.applyCond.Signal()
	}
	rf.mu.Unlock()
	return rf
}

func (rf *Raft) baseIndexLocked() int {
	return rf.log[0].Index
}

func (rf *Raft) lastLogIndexLocked() int {
	return rf.log[len(rf.log)-1].Index
}

func (rf *Raft) lastLogTermLocked() int {
	return rf.log[len(rf.log)-1].Term
}

func (rf *Raft) logTermLocked(index int) int {
	return rf.log[index-rf.baseIndexLocked()].Term
}

func (rf *Raft) logEntryLocked(index int) LogEntry {
	return rf.log[index-rf.baseIndexLocked()]
}

func (rf *Raft) resetElectionTimerLocked() {
	span := electionTimeoutMax - electionTimeoutMin
	jitter := time.Duration(rf.rng.Int63n(int64(span)))
	rf.electionDeadline = time.Now().Add(electionTimeoutMin + jitter)
}

func (rf *Raft) encodeStateLocked() []byte {
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	ps := PersistentState{
		CurrentTerm:       rf.currentTerm,
		VotedFor:          rf.votedFor,
		LastIncludedIndex: rf.lastIncludedIndex,
		LastIncludedTerm:  rf.lastIncludedTerm,
		Log:               rf.log,
	}
	if err := enc.Encode(ps); err != nil {
		panic(fmt.Sprintf("raft encode state failed: %v", err))
	}
	return buf.Bytes()
}

func (rf *Raft) persistLocked() {
	rf.persister.SaveRaftState(rf.encodeStateLocked())
}

func (rf *Raft) persistWithSnapshotLocked(snapshot []byte) {
	rf.persister.Save(rf.encodeStateLocked(), snapshot)
}

func (rf *Raft) readPersist(data []byte) {
	if len(data) == 0 {
		return
	}
	var ps PersistentState
	dec := gob.NewDecoder(bytes.NewBuffer(data))
	if err := dec.Decode(&ps); err != nil {
		panic(fmt.Sprintf("raft decode state failed: %v", err))
	}
	rf.currentTerm = ps.CurrentTerm
	rf.votedFor = ps.VotedFor
	rf.lastIncludedIndex = ps.LastIncludedIndex
	rf.lastIncludedTerm = ps.LastIncludedTerm
	if len(ps.Log) > 0 {
		rf.log = ps.Log
	} else {
		rf.log = []LogEntry{{Index: rf.lastIncludedIndex, Term: rf.lastIncludedTerm}}
	}
}

func (rf *Raft) becomeFollowerLocked(term int) {
	rf.role = Follower
	rf.currentTerm = term
	rf.votedFor = -1
	rf.leaderID = -1
	rf.persistLocked()
	rf.readCond.Broadcast()
}

func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.role == Leader
}

func (rf *Raft) GetLogCopy() (int, []LogEntry) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	cp := make([]LogEntry, len(rf.log))
	copy(cp, rf.log)
	return rf.lastIncludedIndex, cp
}

// Start proposes a new command to the Raft log if this node is currently the leader.
func (rf *Raft) Start(cmd Command) (index int, term int, isLeader bool) {
	rf.mu.Lock()
	if rf.role != Leader || rf.Killed() {
		term = rf.currentTerm
		rf.mu.Unlock()
		return -1, term, false
	}
	index = rf.lastLogIndexLocked() + 1
	term = rf.currentTerm
	rf.log = append(rf.log, LogEntry{
		Index:   index,
		Term:    term,
		Command: cmd,
	})
	rf.matchIndex[rf.me] = index
	rf.nextIndex[rf.me] = index + 1
	rf.persistLocked()
	rf.mu.Unlock()

	go rf.broadcastAppendEntries(term)
	return index, term, true
}

// ReadIndex confirms leadership via a quorum heartbeat round without appending a log entry,
// then waits until lastApplied >= readIndex before returning a linearizable read barrier.
func (rf *Raft) ReadIndex(timeout time.Duration) (int, bool) {
	deadline := time.Now().Add(timeout)

	rf.mu.Lock()
	if rf.Killed() || rf.role != Leader {
		rf.mu.Unlock()
		return 0, false
	}
	term := rf.currentTerm
	readIdx := rf.commitIndex
	peers := append([]int(nil), rf.peers...)
	majority := len(peers)/2 + 1

	type hbReq struct {
		peer int
		args AppendEntriesArgs
	}
	reqs := make([]hbReq, 0, len(peers)-1)
	base := rf.baseIndexLocked()
	lastIdx := rf.lastLogIndexLocked()
	for _, peer := range peers {
		if peer == rf.me {
			continue
		}
		prevIdx := rf.nextIndex[peer] - 1
		if prevIdx > lastIdx {
			prevIdx = lastIdx
		}
		if prevIdx < base {
			prevIdx = base
		}
		reqs = append(reqs, hbReq{
			peer: peer,
			args: AppendEntriesArgs{
				Term:         term,
				LeaderID:     rf.me,
				PrevLogIndex: prevIdx,
				PrevLogTerm:  rf.logTermLocked(prevIdx),
				Entries:      nil,
				LeaderCommit: rf.commitIndex,
			},
		})
	}
	rf.mu.Unlock()

	ackCh := make(chan bool, len(reqs))
	for _, req := range reqs {
		go func(r hbReq) {
			var reply AppendEntriesReply
			if !rf.net.CallAppendEntries(rf.me, r.peer, &r.args, &reply) {
				ackCh <- false
				return
			}
			rf.mu.Lock()
			if !rf.Killed() && reply.Term > rf.currentTerm {
				rf.becomeFollowerLocked(reply.Term)
				rf.mu.Unlock()
				ackCh <- false
				return
			}
			ok := !rf.Killed() && rf.role == Leader && rf.currentTerm == term && reply.Term <= term
			rf.mu.Unlock()
			ackCh <- ok
		}(req)
	}

	acks := 1
	responses := 0
	rem := time.Until(deadline)
	if rem <= 0 {
		return 0, false
	}
	timer := time.NewTimer(rem)
	defer timer.Stop()

	for acks < majority && responses < len(reqs) {
		select {
		case ok := <-ackCh:
			responses++
			if ok {
				acks++
			}
		case <-timer.C:
			return 0, false
		}
	}
	if acks < majority {
		return 0, false
	}

	rem = time.Until(deadline)
	if rem <= 0 {
		rem = time.Millisecond
	}
	wakeup := time.AfterFunc(rem, func() {
		rf.mu.Lock()
		rf.readCond.Broadcast()
		rf.mu.Unlock()
	})
	defer wakeup.Stop()

	rf.mu.Lock()
	defer rf.mu.Unlock()
	for !rf.Killed() && rf.role == Leader && rf.currentTerm == term && rf.lastApplied < readIdx && time.Now().Before(deadline) {
		rf.readCond.Wait()
	}
	if rf.Killed() || rf.role != Leader || rf.currentTerm != term || rf.lastApplied < readIdx {
		return 0, false
	}
	return readIdx, true
}

// Snapshot compacts the log up through index and persists the state machine snapshot.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if index <= rf.baseIndexLocked() || index > rf.lastLogIndexLocked() {
		return
	}
	snapTerm := rf.logTermLocked(index)
	suffixStart := index - rf.baseIndexLocked() + 1
	newLog := make([]LogEntry, 1, 1+len(rf.log)-suffixStart)
	newLog[0] = LogEntry{Index: index, Term: snapTerm}
	newLog = append(newLog, rf.log[suffixStart:]...)

	rf.log = newLog
	rf.lastIncludedIndex = index
	rf.lastIncludedTerm = snapTerm
	if rf.commitIndex < index {
		rf.commitIndex = index
	}
	rf.persistWithSnapshotLocked(snapshot)
}

func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
	rf.net.Unregister(rf.me)
	rf.mu.Lock()
	rf.applyCond.Broadcast()
	rf.readCond.Broadcast()
	rf.mu.Unlock()
	rf.wg.Wait()
}

func (rf *Raft) Killed() bool {
	return atomic.LoadInt32(&rf.dead) == 1
}

// PreVote implements Ongaro PhD §9.6 without mutating persistent term or vote state.
func (rf *Raft) PreVote(args *PreVoteArgs, reply *PreVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.Killed() {
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
		return
	}

	reply.Term = rf.currentTerm

	if rf.role == Leader || (!rf.lastLeaderContact.IsZero() && time.Since(rf.lastLeaderContact) < leaderLeaseTimeout) {
		reply.VoteGranted = false
		return
	}
	if args.NextTerm < rf.currentTerm {
		reply.VoteGranted = false
		return
	}

	lastIdx := rf.lastLogIndexLocked()
	lastTerm := rf.lastLogTermLocked()
	upToDate := args.LastLogTerm > lastTerm || (args.LastLogTerm == lastTerm && args.LastLogIndex >= lastIdx)
	reply.VoteGranted = upToDate
}

func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.Killed() {
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
		return
	}

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
		return
	}

	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
	}

	reply.Term = rf.currentTerm
	lastIdx := rf.lastLogIndexLocked()
	lastTerm := rf.lastLogTermLocked()
	upToDate := args.LastLogTerm > lastTerm || (args.LastLogTerm == lastTerm && args.LastLogIndex >= lastIdx)

	if (rf.votedFor == -1 || rf.votedFor == args.CandidateID) && upToDate {
		rf.votedFor = args.CandidateID
		rf.resetElectionTimerLocked()
		rf.persistLocked()
		reply.VoteGranted = true
	} else {
		reply.VoteGranted = false
	}
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.Killed() {
		reply.Term = rf.currentTerm
		reply.Success = false
		return
	}

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.Success = false
		return
	}

	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
	} else if rf.role != Follower {
		rf.role = Follower
		rf.readCond.Broadcast()
	}
	rf.leaderID = args.LeaderID
	rf.lastLeaderContact = time.Now()
	rf.resetElectionTimerLocked()
	reply.Term = rf.currentTerm

	base := rf.baseIndexLocked()
	last := rf.lastLogIndexLocked()

	if args.PrevLogIndex < base {
		reply.Success = false
		reply.ConflictTerm = -1
		reply.ConflictIndex = base + 1
		return
	}

	if args.PrevLogIndex > last {
		reply.Success = false
		reply.ConflictTerm = -1
		reply.ConflictIndex = last + 1
		return
	}

	// Fast conflict backtracking on term mismatch at PrevLogIndex.
	if rf.logTermLocked(args.PrevLogIndex) != args.PrevLogTerm {
		conflictTerm := rf.logTermLocked(args.PrevLogIndex)
		conflictIdx := args.PrevLogIndex
		for conflictIdx > base+1 && rf.logTermLocked(conflictIdx-1) == conflictTerm {
			conflictIdx--
		}
		reply.Success = false
		reply.ConflictTerm = conflictTerm
		reply.ConflictIndex = conflictIdx
		return
	}

	// Reconcile entries without truncating valid suffixes from delayed RPCs.
	modified := false
	for i, entry := range args.Entries {
		idx := args.PrevLogIndex + 1 + i
		if idx <= rf.lastLogIndexLocked() {
			if rf.logTermLocked(idx) != entry.Term {
				rf.log = rf.log[:idx-base]
				rf.log = append(rf.log, args.Entries[i:]...)
				modified = true
				break
			}
		} else {
			rf.log = append(rf.log, args.Entries[i:]...)
			modified = true
			break
		}
	}
	if modified {
		rf.persistLocked()
	}

	if args.LeaderCommit > rf.commitIndex {
		lastNewEntry := args.PrevLogIndex + len(args.Entries)
		newCommit := args.LeaderCommit
		if lastNewEntry < newCommit {
			newCommit = lastNewEntry
		}
		if newCommit > rf.commitIndex {
			rf.commitIndex = newCommit
			rf.applyCond.Signal()
		}
	}

	reply.Success = true
}

func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.Killed() {
		reply.Term = rf.currentTerm
		return
	}

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		return
	}

	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
	} else if rf.role != Follower {
		rf.role = Follower
		rf.readCond.Broadcast()
	}
	rf.leaderID = args.LeaderID
	rf.lastLeaderContact = time.Now()
	rf.resetElectionTimerLocked()
	reply.Term = rf.currentTerm

	if args.LastIncludedIndex <= rf.baseIndexLocked() || args.LastIncludedIndex <= rf.commitIndex {
		return
	}

	if args.LastIncludedIndex <= rf.lastLogIndexLocked() && rf.logTermLocked(args.LastIncludedIndex) == args.LastIncludedTerm {
		suffixStart := args.LastIncludedIndex - rf.baseIndexLocked() + 1
		newLog := make([]LogEntry, 1, 1+len(rf.log)-suffixStart)
		newLog[0] = LogEntry{Index: args.LastIncludedIndex, Term: args.LastIncludedTerm}
		newLog = append(newLog, rf.log[suffixStart:]...)
		rf.log = newLog
	} else {
		rf.log = []LogEntry{{Index: args.LastIncludedIndex, Term: args.LastIncludedTerm}}
	}

	rf.lastIncludedIndex = args.LastIncludedIndex
	rf.lastIncludedTerm = args.LastIncludedTerm
	rf.commitIndex = args.LastIncludedIndex

	snapCopy := cloneBytes(args.Data)
	rf.pendingSnapshot = snapCopy
	rf.pendingSnapIndex = args.LastIncludedIndex
	rf.pendingSnapTerm = args.LastIncludedTerm

	rf.persistWithSnapshotLocked(snapCopy)
	rf.applyCond.Signal()
}

func (rf *Raft) ticker() {
	defer rf.wg.Done()
	for !rf.Killed() {
		time.Sleep(10 * time.Millisecond)

		rf.mu.Lock()
		if rf.Killed() {
			rf.mu.Unlock()
			return
		}
		if rf.role != Leader && time.Now().After(rf.electionDeadline) {
			rf.startPreVoteLocked()
		}
		rf.mu.Unlock()
	}
}

// startPreVoteLocked probes peers at nextTerm = currentTerm + 1 without mutating currentTerm.
func (rf *Raft) startPreVoteLocked() {
	rf.role = Follower
	rf.resetElectionTimerLocked()

	baseTerm := rf.currentTerm
	nextTerm := baseTerm + 1
	lastIdx := rf.lastLogIndexLocked()
	lastTerm := rf.lastLogTermLocked()
	peers := append([]int(nil), rf.peers...)

	var preVotes int32 = 1
	majority := int32(len(peers)/2 + 1)

	for _, peer := range peers {
		if peer == rf.me {
			continue
		}
		go func(peerID int) {
			args := PreVoteArgs{
				NextTerm:     nextTerm,
				CandidateID:  rf.me,
				LastLogIndex: lastIdx,
				LastLogTerm:  lastTerm,
			}
			var reply PreVoteReply
			if !rf.net.CallPreVote(rf.me, peerID, &args, &reply) {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()

			if rf.Killed() || rf.role != Follower || rf.currentTerm != baseTerm {
				return
			}
			if reply.VoteGranted {
				if atomic.AddInt32(&preVotes, 1) == majority {
					rf.startElectionLocked()
				}
			}
		}(peer)
	}
}

func (rf *Raft) startElectionLocked() {
	rf.role = Candidate
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.leaderID = -1
	rf.resetElectionTimerLocked()
	rf.persistLocked()

	term := rf.currentTerm
	lastIdx := rf.lastLogIndexLocked()
	lastTerm := rf.lastLogTermLocked()
	peers := append([]int(nil), rf.peers...)

	var votes int32 = 1
	majority := int32(len(peers)/2 + 1)

	for _, peer := range peers {
		if peer == rf.me {
			continue
		}
		go func(peerID int) {
			args := RequestVoteArgs{
				Term:         term,
				CandidateID:  rf.me,
				LastLogIndex: lastIdx,
				LastLogTerm:  lastTerm,
			}
			var reply RequestVoteReply
			if !rf.net.CallRequestVote(rf.me, peerID, &args, &reply) {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()

			if rf.Killed() {
				return
			}
			if reply.Term > rf.currentTerm {
				rf.becomeFollowerLocked(reply.Term)
				return
			}
			if rf.role != Candidate || rf.currentTerm != term {
				return
			}
			if reply.VoteGranted {
				if atomic.AddInt32(&votes, 1) == majority {
					rf.becomeLeaderLocked()
				}
			}
		}(peer)
	}
}

func (rf *Raft) becomeLeaderLocked() {
	rf.role = Leader
	rf.leaderID = rf.me
	rf.lastLeaderContact = time.Now()
	lastIdx := rf.lastLogIndexLocked()
	for i := range rf.peers {
		rf.nextIndex[i] = lastIdx + 1
		rf.matchIndex[i] = 0
	}
	rf.matchIndex[rf.me] = lastIdx
	term := rf.currentTerm

	if rf.net.onBecomeLead != nil {
		rf.net.onBecomeLead(term, rf.me)
	}

	rf.wg.Add(1)
	go rf.heartbeatLoop(term)
}

func (rf *Raft) heartbeatLoop(term int) {
	defer rf.wg.Done()
	for !rf.Killed() {
		rf.mu.Lock()
		if rf.role != Leader || rf.currentTerm != term {
			rf.mu.Unlock()
			return
		}
		rf.mu.Unlock()

		rf.broadcastAppendEntries(term)
		time.Sleep(heartbeatInterval)
	}
}

func (rf *Raft) broadcastAppendEntries(term int) {
	rf.mu.Lock()
	if rf.Killed() || rf.role != Leader || rf.currentTerm != term {
		rf.mu.Unlock()
		return
	}
	peers := append([]int(nil), rf.peers...)
	rf.mu.Unlock()

	for _, peer := range peers {
		if peer == rf.me {
			continue
		}
		go rf.replicateToPeer(peer, term)
	}
}

func (rf *Raft) replicateToPeer(peer int, term int) {
	rf.mu.Lock()
	if rf.Killed() || rf.role != Leader || rf.currentTerm != term {
		rf.mu.Unlock()
		return
	}

	base := rf.baseIndexLocked()
	nextIdx := rf.nextIndex[peer]

	// Fall back to InstallSnapshot when peer needs entries already compacted away.
	if nextIdx <= base {
		snapArgs := InstallSnapshotArgs{
			Term:              rf.currentTerm,
			LeaderID:          rf.me,
			LastIncludedIndex: rf.lastIncludedIndex,
			LastIncludedTerm:  rf.lastIncludedTerm,
			Data:              rf.persister.ReadSnapshot(),
		}
		rf.mu.Unlock()

		var snapReply InstallSnapshotReply
		if !rf.net.CallInstallSnapshot(rf.me, peer, &snapArgs, &snapReply) {
			return
		}

		rf.mu.Lock()
		defer rf.mu.Unlock()
		if rf.Killed() {
			return
		}
		if snapReply.Term > rf.currentTerm {
			rf.becomeFollowerLocked(snapReply.Term)
			return
		}
		if rf.role != Leader || rf.currentTerm != term {
			return
		}
		if snapArgs.LastIncludedIndex > rf.matchIndex[peer] {
			rf.matchIndex[peer] = snapArgs.LastIncludedIndex
			rf.nextIndex[peer] = snapArgs.LastIncludedIndex + 1
		}
		return
	}

	prevLogIndex := nextIdx - 1
	if prevLogIndex > rf.lastLogIndexLocked() {
		prevLogIndex = rf.lastLogIndexLocked()
	}
	prevLogTerm := rf.logTermLocked(prevLogIndex)
	entriesStart := prevLogIndex - base + 1
	var entries []LogEntry
	if entriesStart < len(rf.log) {
		entries = make([]LogEntry, len(rf.log)-entriesStart)
		copy(entries, rf.log[entriesStart:])
	}
	args := AppendEntriesArgs{
		Term:         rf.currentTerm,
		LeaderID:     rf.me,
		PrevLogIndex: prevLogIndex,
		PrevLogTerm:  prevLogTerm,
		Entries:      entries,
		LeaderCommit: rf.commitIndex,
	}
	rf.mu.Unlock()

	var reply AppendEntriesReply
	if !rf.net.CallAppendEntries(rf.me, peer, &args, &reply) {
		return
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.Killed() {
		return
	}
	if reply.Term > rf.currentTerm {
		rf.becomeFollowerLocked(reply.Term)
		return
	}
	if rf.role != Leader || rf.currentTerm != term {
		return
	}

	if reply.Success {
		newMatch := args.PrevLogIndex + len(args.Entries)
		if newMatch > rf.matchIndex[peer] {
			rf.matchIndex[peer] = newMatch
			rf.nextIndex[peer] = newMatch + 1
		}
		rf.advanceCommitIndexLocked()
	} else {
		// Fast conflict backtracking (Ongaro & Ousterhout §5.3).
		if reply.ConflictTerm == -1 {
			rf.nextIndex[peer] = reply.ConflictIndex
		} else {
			foundIdx := -1
			for idx := rf.lastLogIndexLocked(); idx > rf.baseIndexLocked(); idx-- {
				if rf.logTermLocked(idx) == reply.ConflictTerm {
					foundIdx = idx
					break
				}
			}
			if foundIdx != -1 {
				rf.nextIndex[peer] = foundIdx + 1
			} else {
				rf.nextIndex[peer] = reply.ConflictIndex
			}
		}
		if rf.nextIndex[peer] < 1 {
			rf.nextIndex[peer] = 1
		}
	}
}

// advanceCommitIndexLocked enforces Raft's Figure 8 current-term commit safety rule.
func (rf *Raft) advanceCommitIndexLocked() {
	nPeers := len(rf.peers)
	majority := nPeers/2 + 1
	lastIdx := rf.lastLogIndexLocked()

	for n := lastIdx; n > rf.commitIndex; n-- {
		if n <= rf.baseIndexLocked() {
			break
		}
		if rf.logTermLocked(n) != rf.currentTerm {
			continue
		}
		replicated := 0
		for _, m := range rf.matchIndex {
			if m >= n {
				replicated++
			}
		}
		if replicated >= majority {
			rf.commitIndex = n
			rf.applyCond.Signal()
			break
		}
	}
}

func (rf *Raft) applier() {
	defer rf.wg.Done()
	for {
		rf.mu.Lock()
		for !rf.Killed() && rf.pendingSnapshot == nil && rf.lastApplied >= rf.commitIndex {
			rf.applyCond.Wait()
		}
		if rf.Killed() {
			rf.mu.Unlock()
			return
		}

		if rf.pendingSnapshot != nil {
			msg := ApplyMsg{
				SnapshotValid: true,
				Snapshot:      rf.pendingSnapshot,
				SnapshotIndex: rf.pendingSnapIndex,
				SnapshotTerm:  rf.pendingSnapTerm,
			}
			rf.pendingSnapshot = nil
			if rf.lastApplied < msg.SnapshotIndex {
				rf.lastApplied = msg.SnapshotIndex
				rf.readCond.Broadcast()
			}
			rf.mu.Unlock()

			rf.applyCh <- msg
			continue
		}

		base := rf.baseIndexLocked()
		if rf.lastApplied < base {
			rf.lastApplied = base
		}
		var msgs []ApplyMsg
		for rf.lastApplied < rf.commitIndex {
			rf.lastApplied++
			entry := rf.logEntryLocked(rf.lastApplied)
			msgs = append(msgs, ApplyMsg{
				CommandValid: true,
				Command:      entry.Command,
				CommandIndex: entry.Index,
				CommandTerm:  entry.Term,
			})
		}
		if len(msgs) > 0 {
			rf.readCond.Broadcast()
		}
		rf.mu.Unlock()

		for _, msg := range msgs {
			if rf.Killed() {
				return
			}
			rf.applyCh <- msg
		}
	}
}

type AppliedRecord struct {
	Index   int
	Term    int
	Command Command
}

type KVSnapshot struct {
	Data             map[string]string
	LastAppliedIndex int
}

type NodeHarness struct {
	id               int
	persister        *Persister
	rf               *Raft
	applyCh          chan ApplyMsg
	stopCh           chan struct{}
	doneCh           chan struct{}
	snapshotInterval int

	mu             sync.Mutex
	kv             map[string]string
	applied        map[int]AppliedRecord
	lastAppliedIdx int
	snapshotsTaken int
	snapshotsInst  int
}

func encodeKVSnapshot(kv map[string]string, lastIdx int) []byte {
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	cp := make(map[string]string, len(kv))
	for k, v := range kv {
		cp[k] = v
	}
	if err := enc.Encode(KVSnapshot{Data: cp, LastAppliedIndex: lastIdx}); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func decodeKVSnapshot(data []byte) KVSnapshot {
	var s KVSnapshot
	dec := gob.NewDecoder(bytes.NewBuffer(data))
	if err := dec.Decode(&s); err != nil {
		panic(err)
	}
	if s.Data == nil {
		s.Data = make(map[string]string)
	}
	return s
}

type TestCluster struct {
	n                int
	peers            []int
	net              *SimNetwork
	nodes            []*NodeHarness
	snapshotInterval int
	seedBase         int64

	// Global safety monitors
	safetyMu      sync.Mutex
	leadersByTerm map[int]map[int]bool
	electionViol  []string
}

func NewTestCluster(n int, snapshotInterval int, seed int64) *TestCluster {
	peers := make([]int, n)
	for i := 0; i < n; i++ {
		peers[i] = i
	}
	c := &TestCluster{
		n:                n,
		peers:            peers,
		net:              NewSimNetwork(n, seed),
		nodes:            make([]*NodeHarness, n),
		snapshotInterval: snapshotInterval,
		seedBase:         seed,
		leadersByTerm:    make(map[int]map[int]bool),
	}
	c.net.onBecomeLead = func(term, leaderID int) {
		c.safetyMu.Lock()
		defer c.safetyMu.Unlock()
		if c.leadersByTerm[term] == nil {
			c.leadersByTerm[term] = make(map[int]bool)
		}
		c.leadersByTerm[term][leaderID] = true
		if len(c.leadersByTerm[term]) > 1 {
			c.electionViol = append(c.electionViol, fmt.Sprintf("term %d had multiple leaders: %v", term, c.leadersByTerm[term]))
		}
	}

	for i := 0; i < n; i++ {
		c.nodes[i] = &NodeHarness{
			id:               i,
			persister:        NewPersister(),
			snapshotInterval: snapshotInterval,
			kv:               make(map[string]string),
			applied:          make(map[int]AppliedRecord),
		}
		c.startNode(i, seed+int64(i+1)*997)
	}
	return c
}

func (c *TestCluster) startNode(id int, seed int64) {
	nh := c.nodes[id]
	nh.mu.Lock()
	nh.kv = make(map[string]string)
	nh.lastAppliedIdx = 0
	nh.applyCh = make(chan ApplyMsg, 256)
	nh.stopCh = make(chan struct{})
	nh.doneCh = make(chan struct{})
	nh.mu.Unlock()

	nh.rf = MakeRaft(id, c.peers, c.net, nh.persister, nh.applyCh, seed)

	go func(node *NodeHarness, applyCh chan ApplyMsg, stopCh chan struct{}, doneCh chan struct{}, rf *Raft) {
		defer close(doneCh)
		for {
			select {
			case <-stopCh:
				return
			case msg := <-applyCh:
				var snapData []byte
				var snapIdx int

				node.mu.Lock()
				if msg.SnapshotValid {
					if msg.SnapshotIndex > node.lastAppliedIdx {
						snap := decodeKVSnapshot(msg.Snapshot)
						node.kv = snap.Data
						node.lastAppliedIdx = msg.SnapshotIndex
						node.snapshotsInst++
					}
				} else if msg.CommandValid {
					if msg.CommandIndex > node.lastAppliedIdx {
						switch msg.Command.Op {
						case "PUT":
							node.kv[msg.Command.Key] = msg.Command.Value
						case "DEL":
							delete(node.kv, msg.Command.Key)
						}
						node.applied[msg.CommandIndex] = AppliedRecord{
							Index:   msg.CommandIndex,
							Term:    msg.CommandTerm,
							Command: msg.Command,
						}
						node.lastAppliedIdx = msg.CommandIndex

						if node.snapshotInterval > 0 && node.lastAppliedIdx%node.snapshotInterval == 0 {
							snapData = encodeKVSnapshot(node.kv, node.lastAppliedIdx)
							snapIdx = node.lastAppliedIdx
							node.snapshotsTaken++
						}
					}
				}
				node.mu.Unlock()

				if snapData != nil {
					rf.Snapshot(snapIdx, snapData)
				}
			}
		}
	}(nh, nh.applyCh, nh.stopCh, nh.doneCh, nh.rf)
}

func (c *TestCluster) CrashNode(id int) {
	nh := c.nodes[id]
	if nh.rf != nil {
		nh.rf.Kill()
		close(nh.stopCh)
		<-nh.doneCh
		nh.rf = nil
	}
}

func (c *TestCluster) RestartNode(id int) {
	c.seedBase += 31337
	c.startNode(id, c.seedBase)
}

func (c *TestCluster) Shutdown() {
	for i := 0; i < c.n; i++ {
		c.CrashNode(i)
	}
}

// WaitForLeader waits until exactly one active leader exists among the specified node IDs.
func (c *TestCluster) WaitForLeader(group []int, timeout time.Duration) (int, int, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		leadersByTerm := make(map[int][]int)
		maxTerm := -1
		for _, id := range group {
			rf := c.nodes[id].rf
			if rf == nil || rf.Killed() {
				continue
			}
			term, isLeader := rf.GetState()
			if isLeader {
				leadersByTerm[term] = append(leadersByTerm[term], id)
				if term > maxTerm {
					maxTerm = term
				}
			}
		}
		for term, leaders := range leadersByTerm {
			if len(leaders) > 1 {
				return -1, term, fmt.Errorf("election safety violation: term %d has leaders %v", term, leaders)
			}
		}
		if maxTerm != -1 && len(leadersByTerm[maxTerm]) == 1 {
			return leadersByTerm[maxTerm][0], maxTerm, nil
		}
		time.Sleep(25 * time.Millisecond)
	}
	return -1, -1, fmt.Errorf("timed out waiting for leader in group %v", group)
}

// SubmitAndWait submits a command to the leader in group and waits for expectedCount nodes in group to apply it.
func (c *TestCluster) SubmitAndWait(group []int, cmd Command, expectedCount int, timeout time.Duration) (int, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		// Find leader in group and propose.
		idx := -1
		for _, id := range group {
			rf := c.nodes[id].rf
			if rf == nil || rf.Killed() {
				continue
			}
			if i, _, ok := rf.Start(cmd); ok {
				idx = i
				break
			}
		}
		if idx == -1 {
			time.Sleep(30 * time.Millisecond)
			continue
		}

		// Wait up to 1.5s for this proposal to commit and apply on expectedCount nodes.
		waitEnd := time.Now().Add(1500 * time.Millisecond)
		if waitEnd.After(deadline) {
			waitEnd = deadline
		}
		for time.Now().Before(waitEnd) {
			count := 0
			matchedCmd := true
			for _, id := range group {
				nh := c.nodes[id]
				if nh.rf == nil || nh.rf.Killed() {
					continue
				}
				nh.mu.Lock()
				rec, ok := nh.applied[idx]
				lastIdx := nh.lastAppliedIdx
				nh.mu.Unlock()
				if ok {
					if rec.Command != cmd {
						matchedCmd = false
						break
					}
					count++
				} else if lastIdx >= idx {
					// Applied via snapshot past idx.
					count++
				}
			}
			if !matchedCmd {
				break // Leader lost leadership and entry was overwritten; retry.
			}
			if count >= expectedCount {
				return idx, nil
			}
			time.Sleep(15 * time.Millisecond)
		}
	}
	return -1, fmt.Errorf("timed out committing %s on %d nodes", cmd, expectedCount)
}

// WaitForAllConverged waits until all nodes in group have lastAppliedIdx >= targetIndex.
func (c *TestCluster) WaitForAllConverged(group []int, targetIndex int, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		allReady := true
		for _, id := range group {
			nh := c.nodes[id]
			if nh.rf == nil || nh.rf.Killed() {
				allReady = false
				break
			}
			nh.mu.Lock()
			idx := nh.lastAppliedIdx
			nh.mu.Unlock()
			if idx < targetIndex {
				allReady = false
				break
			}
		}
		if allReady {
			return nil
		}
		time.Sleep(25 * time.Millisecond)
	}
	return fmt.Errorf("timed out waiting for group %v to converge to index %d", group, targetIndex)
}

// LinearizableGet performs a Raft ReadIndex barrier on nodeID and reads key once applied.
func (c *TestCluster) LinearizableGet(nodeID int, key string, timeout time.Duration) (string, bool, int, error) {
	nh := c.nodes[nodeID]
	if nh.rf == nil || nh.rf.Killed() {
		return "", false, 0, fmt.Errorf("node %d is unavailable", nodeID)
	}
	deadline := time.Now().Add(timeout)
	readIdx, ok := nh.rf.ReadIndex(timeout)
	if !ok {
		return "", false, 0, fmt.Errorf("node %d rejected ReadIndex (not leader or lost quorum)", nodeID)
	}
	for time.Now().Before(deadline) {
		nh.mu.Lock()
		if nh.lastAppliedIdx >= readIdx {
			val, exists := nh.kv[key]
			nh.mu.Unlock()
			return val, exists, readIdx, nil
		}
		nh.mu.Unlock()
		time.Sleep(2 * time.Millisecond)
	}
	return "", false, readIdx, fmt.Errorf("timed out waiting for node %d state machine to reach readIdx %d", nodeID, readIdx)
}

// VerifySafetyInvariants checks:
//  1. Election Safety: at most one leader elected per term across entire run.
//  2. State Machine Safety: no two nodes ever applied different commands at the same index.
//  3. Log Matching: if two logs contain an entry with the same index and term,
//     then all preceding entries in both logs are identical.
//  4. Final KV Consistency: all alive nodes at the same lastAppliedIdx have identical KV maps.
func (c *TestCluster) VerifySafetyInvariants(group []int) error {
	// 1. Election safety
	c.safetyMu.Lock()
	if len(c.electionViol) > 0 {
		msg := c.electionViol[0]
		c.safetyMu.Unlock()
		return fmt.Errorf("election safety violated: %s", msg)
	}
	c.safetyMu.Unlock()

	// 2. State Machine Safety across all historical applied records
	committedByIndex := make(map[int]Command)
	for _, nh := range c.nodes {
		nh.mu.Lock()
		for idx, rec := range nh.applied {
			if prev, exists := committedByIndex[idx]; exists {
				if prev != rec.Command {
					nh.mu.Unlock()
					return fmt.Errorf("state machine safety violated at index %d: %s vs %s", idx, prev, rec.Command)
				}
			} else {
				committedByIndex[idx] = rec.Command
			}
		}
		nh.mu.Unlock()
	}

	// 3. Log Matching Property across all live nodes
	type nodeLog struct {
		id   int
		base int
		log  []LogEntry
	}
	var logs []nodeLog
	for _, id := range group {
		rf := c.nodes[id].rf
		if rf == nil || rf.Killed() {
			continue
		}
		base, cp := rf.GetLogCopy()
		logs = append(logs, nodeLog{id: id, base: base, log: cp})
	}
	for i := 0; i < len(logs); i++ {
		for j := i + 1; j < len(logs); j++ {
			a, b := logs[i], logs[j]
			minBase := a.base
			if b.base > minBase {
				minBase = b.base
			}
			aLast := a.log[len(a.log)-1].Index
			bLast := b.log[len(b.log)-1].Index
			maxIdx := aLast
			if bLast < maxIdx {
				maxIdx = bLast
			}
			// Find highest index where both have same term.
			matchedHigh := -1
			for idx := maxIdx; idx > minBase; idx-- {
				ea := a.log[idx-a.base]
				eb := b.log[idx-b.base]
				if ea.Term == eb.Term {
					matchedHigh = idx
					break
				}
			}
			if matchedHigh != -1 {
				for idx := minBase + 1; idx <= matchedHigh; idx++ {
					ea := a.log[idx-a.base]
					eb := b.log[idx-b.base]
					if ea.Term != eb.Term || ea.Command != eb.Command {
						return fmt.Errorf("log matching violated between node %d and %d at index %d (matched at %d): %+v vs %+v",
							a.id, b.id, idx, matchedHigh, ea, eb)
					}
				}
			}
		}
	}

	// 4. Final KV Map Equality for nodes at identical lastAppliedIdx
	var refID = -1
	var refIdx int
	var refKV map[string]string
	for _, id := range group {
		nh := c.nodes[id]
		if nh.rf == nil || nh.rf.Killed() {
			continue
		}
		nh.mu.Lock()
		if refID == -1 {
			refID = id
			refIdx = nh.lastAppliedIdx
			refKV = make(map[string]string, len(nh.kv))
			for k, v := range nh.kv {
				refKV[k] = v
			}
		} else if nh.lastAppliedIdx == refIdx {
			if len(nh.kv) != len(refKV) {
				nh.mu.Unlock()
				return fmt.Errorf("KV state length mismatch between node %d (%d) and %d (%d) at idx %d",
					refID, len(refKV), id, len(nh.kv), refIdx)
			}
			for k, v := range refKV {
				if got, ok := nh.kv[k]; !ok || got != v {
					nh.mu.Unlock()
					return fmt.Errorf("KV mismatch on key %q between node %d (%q) and %d (%q)",
						k, refID, v, id, got)
				}
			}
		}
		nh.mu.Unlock()
	}

	return nil
}

type TestResult struct {
	Name     string
	Passed   bool
	Duration time.Duration
	Details  string
}

func runTest1InitialElectionAndAgreement() TestResult {
	start := time.Now()
	all := []int{0, 1, 2, 3, 4}
	c := NewTestCluster(5, 0, 1001)
	defer c.Shutdown()

	leader, term, err := c.WaitForLeader(all, 3*time.Second)
	if err != nil {
		return TestResult{Name: "1. Initial Leader Election & 5-Node Agreement", Duration: time.Since(start), Details: err.Error()}
	}

	lastIdx := 0
	for i := 1; i <= 20; i++ {
		cmd := Command{Op: "PUT", Key: fmt.Sprintf("k%d", i), Value: fmt.Sprintf("v%d", i)}
		idx, err := c.SubmitAndWait(all, cmd, 5, 5*time.Second)
		if err != nil {
			return TestResult{Name: "1. Initial Leader Election & 5-Node Agreement", Duration: time.Since(start), Details: err.Error()}
		}
		lastIdx = idx
	}

	if err := c.WaitForAllConverged(all, lastIdx, 3*time.Second); err != nil {
		return TestResult{Name: "1. Initial Leader Election & 5-Node Agreement", Duration: time.Since(start), Details: err.Error()}
	}
	if err := c.VerifySafetyInvariants(all); err != nil {
		return TestResult{Name: "1. Initial Leader Election & 5-Node Agreement", Duration: time.Since(start), Details: err.Error()}
	}

	return TestResult{
		Name:     "1. Initial Leader Election & 5-Node Agreement",
		Passed:   true,
		Duration: time.Since(start),
		Details:  fmt.Sprintf("elected node %d (term %d), replicated 20/20 commands identically across 5 nodes", leader, term),
	}
}

func runTest2LeaderCrashAndFailover() TestResult {
	start := time.Now()
	all := []int{0, 1, 2, 3, 4}
	c := NewTestCluster(5, 0, 2002)
	defer c.Shutdown()

	leader1, term1, err := c.WaitForLeader(all, 3*time.Second)
	if err != nil {
		return TestResult{Name: "2. Leader Crash, Failover & Recovery", Duration: time.Since(start), Details: err.Error()}
	}

	for i := 1; i <= 8; i++ {
		if _, err := c.SubmitAndWait(all, Command{Op: "PUT", Key: fmt.Sprintf("pre_%d", i), Value: fmt.Sprintf("val_%d", i)}, 5, 5*time.Second); err != nil {
			return TestResult{Name: "2. Leader Crash, Failover & Recovery", Duration: time.Since(start), Details: err.Error()}
		}
	}

	// Crash active leader.
	c.CrashNode(leader1)
	survivors := make([]int, 0, 4)
	for _, id := range all {
		if id != leader1 {
			survivors = append(survivors, id)
		}
	}

	leader2, term2, err := c.WaitForLeader(survivors, 3*time.Second)
	if err != nil {
		return TestResult{Name: "2. Leader Crash, Failover & Recovery", Duration: time.Since(start), Details: err.Error()}
	}
	if leader2 == leader1 || term2 <= term1 {
		return TestResult{Name: "2. Leader Crash, Failover & Recovery", Duration: time.Since(start), Details: fmt.Sprintf("expected new leader & higher term: got node %d term %d", leader2, term2)}
	}

	lastIdx := 0
	for i := 1; i <= 10; i++ {
		idx, err := c.SubmitAndWait(survivors, Command{Op: "PUT", Key: fmt.Sprintf("post_%d", i), Value: fmt.Sprintf("val_%d", i)}, 4, 5*time.Second)
		if err != nil {
			return TestResult{Name: "2. Leader Crash, Failover & Recovery", Duration: time.Since(start), Details: err.Error()}
		}
		lastIdx = idx
	}

	// Restart crashed leader from durable Persister and verify catch-up.
	c.RestartNode(leader1)
	if err := c.WaitForAllConverged(all, lastIdx, 4*time.Second); err != nil {
		return TestResult{Name: "2. Leader Crash, Failover & Recovery", Duration: time.Since(start), Details: err.Error()}
	}
	if err := c.VerifySafetyInvariants(all); err != nil {
		return TestResult{Name: "2. Leader Crash, Failover & Recovery", Duration: time.Since(start), Details: err.Error()}
	}

	return TestResult{
		Name:     "2. Leader Crash, Failover & Recovery",
		Passed:   true,
		Duration: time.Since(start),
		Details:  fmt.Sprintf("crashed leader %d (term %d) -> elected node %d (term %d), restarted node %d caught up to idx %d", leader1, term1, leader2, term2, leader1, lastIdx),
	}
}

func runTest3NetworkPartitionAndRollback() TestResult {
	start := time.Now()
	all := []int{0, 1, 2, 3, 4}
	c := NewTestCluster(5, 0, 3003)
	defer c.Shutdown()

	oldLeader, _, err := c.WaitForLeader(all, 3*time.Second)
	if err != nil {
		return TestResult{Name: "3. Network Partition (3 vs 2) & Conflict Rollback", Duration: time.Since(start), Details: err.Error()}
	}

	// Commit baseline entries before partition.
	baseIdx := 0
	for i := 1; i <= 5; i++ {
		idx, err := c.SubmitAndWait(all, Command{Op: "PUT", Key: fmt.Sprintf("base_%d", i), Value: "ok"}, 5, 5*time.Second)
		if err != nil {
			return TestResult{Name: "3. Network Partition (3 vs 2) & Conflict Rollback", Duration: time.Since(start), Details: err.Error()}
		}
		baseIdx = idx
	}

	// Place oldLeader + 1 follower in minority (2 nodes), other 3 in majority.
	minority := []int{oldLeader, (oldLeader + 1) % 5}
	majority := make([]int, 0, 3)
	for _, id := range all {
		if id != minority[0] && id != minority[1] {
			majority = append(majority, id)
		}
	}
	c.net.Partition(majority, minority)

	// Submit divergent commands to stale leader in minority: they MUST NOT commit!
	uncommittedAccepted := 0
	for i := 1; i <= 5; i++ {
		if _, _, ok := c.nodes[oldLeader].rf.Start(Command{Op: "PUT", Key: "stale", Value: fmt.Sprintf("divergent_%d", i)}); ok {
			uncommittedAccepted++
		}
	}

	// Wait briefly and verify minority made zero commit progress past baseIdx.
	time.Sleep(450 * time.Millisecond)
	for _, id := range minority {
		c.nodes[id].mu.Lock()
		got := c.nodes[id].lastAppliedIdx
		c.nodes[id].mu.Unlock()
		if got > baseIdx {
			return TestResult{Name: "3. Network Partition (3 vs 2) & Conflict Rollback", Duration: time.Since(start), Details: fmt.Sprintf("minority node %d committed idx %d > base %d during partition!", id, got, baseIdx)}
		}
	}

	// Majority must elect a new leader and commit 10 commands.
	majLeader, majTerm, err := c.WaitForLeader(majority, 3*time.Second)
	if err != nil {
		return TestResult{Name: "3. Network Partition (3 vs 2) & Conflict Rollback", Duration: time.Since(start), Details: err.Error()}
	}
	finalIdx := baseIdx
	for i := 1; i <= 10; i++ {
		idx, err := c.SubmitAndWait(majority, Command{Op: "PUT", Key: fmt.Sprintf("maj_%d", i), Value: fmt.Sprintf("committed_%d", i)}, 3, 5*time.Second)
		if err != nil {
			return TestResult{Name: "3. Network Partition (3 vs 2) & Conflict Rollback", Duration: time.Since(start), Details: err.Error()}
		}
		finalIdx = idx
	}

	// Asymmetric heal phase first (majority -> minority one-way), then full heal.
	for _, m := range majority {
		for _, k := range minority {
			c.net.SetLink(m, k, true)
		}
	}
	time.Sleep(120 * time.Millisecond)
	c.net.HealAll()

	// Submit one more command after heal to ensure full cluster agreement and rollback of minority logs.
	finalIdx, err = c.SubmitAndWait(all, Command{Op: "PUT", Key: "after_heal", Value: "converged"}, 5, 5*time.Second)
	if err != nil {
		return TestResult{Name: "3. Network Partition (3 vs 2) & Conflict Rollback", Duration: time.Since(start), Details: err.Error()}
	}
	if err := c.WaitForAllConverged(all, finalIdx, 4*time.Second); err != nil {
		return TestResult{Name: "3. Network Partition (3 vs 2) & Conflict Rollback", Duration: time.Since(start), Details: err.Error()}
	}

	// Verify none of the stale divergent keys exist on any node.
	for _, id := range all {
		c.nodes[id].mu.Lock()
		if v, exists := c.nodes[id].kv["stale"]; exists {
			c.nodes[id].mu.Unlock()
			return TestResult{Name: "3. Network Partition (3 vs 2) & Conflict Rollback", Duration: time.Since(start), Details: fmt.Sprintf("node %d retained uncommitted stale key=%q", id, v)}
		}
		c.nodes[id].mu.Unlock()
	}

	if err := c.VerifySafetyInvariants(all); err != nil {
		return TestResult{Name: "3. Network Partition (3 vs 2) & Conflict Rollback", Duration: time.Since(start), Details: err.Error()}
	}

	return TestResult{
		Name:     "3. Network Partition (3 vs 2) & Conflict Rollback",
		Passed:   true,
		Duration: time.Since(start),
		Details:  fmt.Sprintf("minority %v blocked (%d divergent entries rolled back), majority %v elected node %d (term %d) & converged to idx %d", minority, uncommittedAccepted, majority, majLeader, majTerm, finalIdx),
	}
}

func runTest4UnreliableNetwork() TestResult {
	start := time.Now()
	all := []int{0, 1, 2, 3, 4}
	c := NewTestCluster(5, 0, 4004)
	defer c.Shutdown()

	// 20% packet drop + 5-25ms jitter on every RPC hop.
	c.net.SetDropRate(0.20)
	c.net.SetDelay(5*time.Millisecond, 25*time.Millisecond)

	if _, _, err := c.WaitForLeader(all, 6*time.Second); err != nil {
		return TestResult{Name: "4. Unreliable Network (20% Drop + Jitter)", Duration: time.Since(start), Details: err.Error()}
	}

	lastIdx := 0
	for i := 1; i <= 25; i++ {
		idx, err := c.SubmitAndWait(all, Command{Op: "PUT", Key: fmt.Sprintf("unrel_%d", i), Value: fmt.Sprintf("ok_%d", i)}, 3, 8*time.Second)
		if err != nil {
			return TestResult{Name: "4. Unreliable Network (20% Drop + Jitter)", Duration: time.Since(start), Details: err.Error()}
		}
		lastIdx = idx
	}

	if err := c.WaitForAllConverged(all, lastIdx, 8*time.Second); err != nil {
		return TestResult{Name: "4. Unreliable Network (20% Drop + Jitter)", Duration: time.Since(start), Details: err.Error()}
	}
	if err := c.VerifySafetyInvariants(all); err != nil {
		return TestResult{Name: "4. Unreliable Network (20% Drop + Jitter)", Duration: time.Since(start), Details: err.Error()}
	}

	st := c.net.Stats()
	totalSent := st.PreVoteSent + st.RequestVoteSent + st.AppendEntriesSent + st.InstallSnapshotSent
	return TestResult{
		Name:     "4. Unreliable Network (20% Drop + Jitter)",
		Passed:   true,
		Duration: time.Since(start),
		Details:  fmt.Sprintf("25/25 commands replicated across 5 nodes despite %d/%d RPCs dropped", st.Dropped, totalSent),
	}
}

func runTest5LogCompactionAndInstallSnapshot() TestResult {
	start := time.Now()
	all := []int{0, 1, 2, 3, 4}
	// Trigger automatic state-machine snapshotting every 10 applied entries.
	c := NewTestCluster(5, 10, 5005)
	defer c.Shutdown()

	leader, _, err := c.WaitForLeader(all, 3*time.Second)
	if err != nil {
		return TestResult{Name: "5. Log Compaction & InstallSnapshot Catch-Up", Duration: time.Since(start), Details: err.Error()}
	}

	// Pick a follower to disconnect while the remaining 4 nodes advance & compact their logs.
	lagged := (leader + 1) % 5
	active := make([]int, 0, 4)
	for _, id := range all {
		if id != lagged {
			active = append(active, id)
		}
	}

	// Commit 5 entries before disconnecting lagged follower.
	for i := 1; i <= 5; i++ {
		if _, err := c.SubmitAndWait(all, Command{Op: "PUT", Key: fmt.Sprintf("init_%d", i), Value: "v0"}, 5, 5*time.Second); err != nil {
			return TestResult{Name: "5. Log Compaction & InstallSnapshot Catch-Up", Duration: time.Since(start), Details: err.Error()}
		}
	}

	c.net.DisconnectNode(lagged)

	// Commit 45 commands on the 4 active nodes -> pushes log past index 50, compacting at 10, 20, 30, 40, 50.
	lastIdx := 0
	for i := 1; i <= 45; i++ {
		op := "PUT"
		key := fmt.Sprintf("snap_%d", i%20)
		val := fmt.Sprintf("gen_%d", i)
		if i%11 == 0 {
			op = "DEL"
			val = ""
		}
		idx, err := c.SubmitAndWait(active, Command{Op: op, Key: key, Value: val}, 4, 5*time.Second)
		if err != nil {
			return TestResult{Name: "5. Log Compaction & InstallSnapshot Catch-Up", Duration: time.Since(start), Details: err.Error()}
		}
		lastIdx = idx
	}

	// Confirm leader actually compacted its log well past the lagged follower's index (5).
	curLeader, _, err := c.WaitForLeader(active, 3*time.Second)
	if err != nil {
		return TestResult{Name: "5. Log Compaction & InstallSnapshot Catch-Up", Duration: time.Since(start), Details: err.Error()}
	}
	leaderBase, leaderLog := c.nodes[curLeader].rf.GetLogCopy()
	if leaderBase < 30 {
		return TestResult{Name: "5. Log Compaction & InstallSnapshot Catch-Up", Duration: time.Since(start), Details: fmt.Sprintf("expected leader compaction >= 30, got base=%d", leaderBase)}
	}

	// Reconnect lagged follower -> leader MUST send InstallSnapshot.
	c.net.ReconnectNode(lagged)

	// Submit 5 more commands so lagged follower also applies live entries after InstallSnapshot.
	for i := 1; i <= 5; i++ {
		idx, err := c.SubmitAndWait(all, Command{Op: "PUT", Key: fmt.Sprintf("post_snap_%d", i), Value: "live"}, 5, 6*time.Second)
		if err != nil {
			return TestResult{Name: "5. Log Compaction & InstallSnapshot Catch-Up", Duration: time.Since(start), Details: err.Error()}
		}
		lastIdx = idx
	}

	if err := c.WaitForAllConverged(all, lastIdx, 5*time.Second); err != nil {
		return TestResult{Name: "5. Log Compaction & InstallSnapshot Catch-Up", Duration: time.Since(start), Details: err.Error()}
	}

	// Crash and restart lagged follower to verify snapshot persistence across restart!
	c.CrashNode(lagged)
	c.RestartNode(lagged)
	if err := c.WaitForAllConverged(all, lastIdx, 5*time.Second); err != nil {
		return TestResult{Name: "5. Log Compaction & InstallSnapshot Catch-Up", Duration: time.Since(start), Details: err.Error()}
	}

	c.nodes[lagged].mu.Lock()
	snapsInstalled := c.nodes[lagged].snapshotsInst
	c.nodes[lagged].mu.Unlock()
	st := c.net.Stats()

	if st.InstallSnapshotSent == 0 || snapsInstalled == 0 {
		return TestResult{Name: "5. Log Compaction & InstallSnapshot Catch-Up", Duration: time.Since(start), Details: fmt.Sprintf("expected InstallSnapshot catch-up, got rpcs=%d installed=%d", st.InstallSnapshotSent, snapsInstalled)}
	}

	if err := c.VerifySafetyInvariants(all); err != nil {
		return TestResult{Name: "5. Log Compaction & InstallSnapshot Catch-Up", Duration: time.Since(start), Details: err.Error()}
	}

	return TestResult{
		Name:     "5. Log Compaction & InstallSnapshot Catch-Up",
		Passed:   true,
		Duration: time.Since(start),
		Details:  fmt.Sprintf("leader compacted to base=%d (in-mem log len=%d); lagged node %d caught up via %d InstallSnapshot RPC(s) & survived restart at idx %d", leaderBase, len(leaderLog), lagged, st.InstallSnapshotSent, lastIdx),
	}
}

func runTest6SafetyInvariantsChurnStress() TestResult {
	start := time.Now()
	all := []int{0, 1, 2, 3, 4}
	c := NewTestCluster(5, 15, 6006)
	defer c.Shutdown()

	c.net.SetDropRate(0.08)
	c.net.SetDelay(2*time.Millisecond, 12*time.Millisecond)

	// Run 3 rounds of rapid leader isolation, concurrent proposals, and heals to stress
	// Election Safety, Log Matching, and State Machine Safety under churn.
	totalCommitted := 0
	lastIdx := 0
	for round := 1; round <= 3; round++ {
		leader, _, err := c.WaitForLeader(all, 4*time.Second)
		if err != nil {
			return TestResult{Name: "6. Safety Invariants Stress (Election / Log Matching / SM Safety)", Duration: time.Since(start), Details: err.Error()}
		}

		// Isolate current leader briefly while remaining 4 nodes elect a successor.
		c.net.DisconnectNode(leader)
		others := make([]int, 0, 4)
		for _, id := range all {
			if id != leader {
				others = append(others, id)
			}
		}

		// Propose a doomed entry on the isolated leader to create conflicting terms.
		c.nodes[leader].rf.Start(Command{Op: "PUT", Key: "doomed", Value: fmt.Sprintf("r%d", round)})

		for j := 1; j <= 6; j++ {
			idx, err := c.SubmitAndWait(others, Command{Op: "PUT", Key: fmt.Sprintf("stress_r%d_%d", round, j), Value: "ok"}, 3, 6*time.Second)
			if err != nil {
				return TestResult{Name: "6. Safety Invariants Stress (Election / Log Matching / SM Safety)", Duration: time.Since(start), Details: err.Error()}
			}
			lastIdx = idx
			totalCommitted++
		}

		c.net.ReconnectNode(leader)
		if err := c.WaitForAllConverged(all, lastIdx, 6*time.Second); err != nil {
			return TestResult{Name: "6. Safety Invariants Stress (Election / Log Matching / SM Safety)", Duration: time.Since(start), Details: err.Error()}
		}
		if err := c.VerifySafetyInvariants(all); err != nil {
			return TestResult{Name: "6. Safety Invariants Stress (Election / Log Matching / SM Safety)", Duration: time.Since(start), Details: err.Error()}
		}
	}

	// Count distinct terms that had an elected leader (all guaranteed <= 1 leader/term).
	c.safetyMu.Lock()
	terms := make([]int, 0, len(c.leadersByTerm))
	for t := range c.leadersByTerm {
		terms = append(terms, t)
	}
	c.safetyMu.Unlock()
	sort.Ints(terms)

	return TestResult{
		Name:     "6. Safety Invariants Stress (Election / Log Matching / SM Safety)",
		Passed:   true,
		Duration: time.Since(start),
		Details:  fmt.Sprintf("0 violations across %d leader terms (%v) and %d committed entries under 3 leader-isolation rounds + 8%% drop", len(terms), terms, totalCommitted),
	}
}

func runTest7PreVoteAndLinearizableReadIndex() TestResult {
	const name = "7. Pre-Vote Non-Disruption & Linearizable ReadIndex"
	start := time.Now()
	all := []int{0, 1, 2, 3, 4}
	c := NewTestCluster(5, 0, 7007)
	defer c.Shutdown()

	leader1, term1, err := c.WaitForLeader(all, 3*time.Second)
	if err != nil {
		return TestResult{Name: name, Duration: time.Since(start), Details: err.Error()}
	}

	for i := 1; i <= 5; i++ {
		if _, err := c.SubmitAndWait(all, Command{Op: "PUT", Key: fmt.Sprintf("pv_%d", i), Value: "init"}, 5, 5*time.Second); err != nil {
			return TestResult{Name: name, Duration: time.Since(start), Details: err.Error()}
		}
	}

	// Part (a): isolate a follower across multiple election timeouts and confirm Pre-Vote
	// keeps its term frozen and avoids disrupting the healthy leader on reconnect.
	isolated := (leader1 + 1) % 5
	active := make([]int, 0, 4)
	for _, id := range all {
		if id != isolated {
			active = append(active, id)
		}
	}
	origTerm, _ := c.nodes[isolated].rf.GetState()
	c.net.DisconnectNode(isolated)

	time.Sleep(700 * time.Millisecond)

	latestIdx := 0
	for i := 1; i <= 3; i++ {
		idx, err := c.SubmitAndWait(active, Command{Op: "PUT", Key: fmt.Sprintf("live_%d", i), Value: "ok"}, 4, 5*time.Second)
		if err != nil {
			return TestResult{Name: name, Duration: time.Since(start), Details: err.Error()}
		}
		latestIdx = idx
	}

	isoTermBefore, isoLeaderBefore := c.nodes[isolated].rf.GetState()
	if isoLeaderBefore || isoTermBefore != origTerm {
		return TestResult{
			Name:     name,
			Duration: time.Since(start),
			Details:  fmt.Sprintf("Pre-Vote failed: isolated follower %d term inflated from %d to %d (isLeader=%v)", isolated, origTerm, isoTermBefore, isoLeaderBefore),
		}
	}

	c.net.ReconnectNode(isolated)
	if err := c.WaitForAllConverged(all, latestIdx, 4*time.Second); err != nil {
		return TestResult{Name: name, Duration: time.Since(start), Details: err.Error()}
	}
	time.Sleep(250 * time.Millisecond)

	curTerm, stillLeader := c.nodes[leader1].rf.GetState()
	if !stillLeader || curTerm != term1 {
		return TestResult{
			Name:     name,
			Duration: time.Since(start),
			Details:  fmt.Sprintf("reconnected follower %d disrupted leader %d: term %d -> %d (isLeader=%v)", isolated, leader1, term1, curTerm, stillLeader),
		}
	}

	// Part (b): verify ReadIndex serves linearizable reads without appending log entries
	// and rejects stale reads on a partitioned deposed leader.
	if _, err := c.SubmitAndWait(all, Command{Op: "PUT", Key: "read_key", Value: "v1"}, 5, 5*time.Second); err != nil {
		return TestResult{Name: name, Duration: time.Since(start), Details: err.Error()}
	}

	_, logBefore := c.nodes[leader1].rf.GetLogCopy()
	val, exists, readIdx1, err := c.LinearizableGet(leader1, "read_key", 2*time.Second)
	if err != nil || !exists || val != "v1" {
		return TestResult{Name: name, Duration: time.Since(start), Details: fmt.Sprintf("leader ReadIndex failed: val=%q exists=%v err=%v", val, exists, err)}
	}
	_, logAfter := c.nodes[leader1].rf.GetLogCopy()
	if len(logBefore) != len(logAfter) {
		return TestResult{Name: name, Duration: time.Since(start), Details: fmt.Sprintf("ReadIndex appended log entries: len %d -> %d", len(logBefore), len(logAfter))}
	}

	// Partition leader1 into a 2-node minority; elect leader2 in the 3-node majority and overwrite read_key.
	minority := []int{leader1, isolated}
	majority := make([]int, 0, 3)
	for _, id := range all {
		if id != minority[0] && id != minority[1] {
			majority = append(majority, id)
		}
	}
	c.net.Partition(majority, minority)

	leader2, term2, err := c.WaitForLeader(majority, 3*time.Second)
	if err != nil {
		return TestResult{Name: name, Duration: time.Since(start), Details: err.Error()}
	}
	writeIdx2, err := c.SubmitAndWait(majority, Command{Op: "PUT", Key: "read_key", Value: "v2"}, 3, 5*time.Second)
	if err != nil {
		return TestResult{Name: name, Duration: time.Since(start), Details: err.Error()}
	}

	// Partitioned leader1 must reject ReadIndex instead of serving stale "v1".
	if staleVal, _, _, staleErr := c.LinearizableGet(leader1, "read_key", 500*time.Millisecond); staleErr == nil {
		return TestResult{Name: name, Duration: time.Since(start), Details: fmt.Sprintf("deposed leader %d served stale ReadIndex value %q", leader1, staleVal)}
	}

	// Majority leader2 must serve linearizable "v2" without appending a log entry.
	_, log2Before := c.nodes[leader2].rf.GetLogCopy()
	val2, exists2, readIdx2, err := c.LinearizableGet(leader2, "read_key", 2*time.Second)
	if err != nil || !exists2 || val2 != "v2" {
		return TestResult{Name: name, Duration: time.Since(start), Details: fmt.Sprintf("majority leader %d ReadIndex failed: val=%q exists=%v err=%v", leader2, val2, exists2, err)}
	}
	_, log2After := c.nodes[leader2].rf.GetLogCopy()
	if len(log2Before) != len(log2After) {
		return TestResult{Name: name, Duration: time.Since(start), Details: fmt.Sprintf("majority ReadIndex appended log entries: len %d -> %d", len(log2Before), len(log2After))}
	}

	c.net.HealAll()
	if err := c.WaitForAllConverged(all, writeIdx2, 4*time.Second); err != nil {
		return TestResult{Name: name, Duration: time.Since(start), Details: err.Error()}
	}
	if err := c.VerifySafetyInvariants(all); err != nil {
		return TestResult{Name: name, Duration: time.Since(start), Details: err.Error()}
	}

	st := c.net.Stats()
	return TestResult{
		Name:     name,
		Passed:   true,
		Duration: time.Since(start),
		Details:  fmt.Sprintf("Pre-Vote kept isolated node %d at term %d (0 disruption, %d PreVote RPCs); ReadIndex served v1@idx=%d & v2@idx=%d (0 log appends) on leader %d (term %d) and rejected stale read on deposed leader %d", isolated, origTerm, st.PreVoteSent, readIdx1, readIdx2, leader2, term2, leader1),
	}
}

func main() {
	fmt.Println("==============================================================================")
	fmt.Println("  Raft Distributed Consensus Engine (Go stdlib) - Verification & Safety Suite")
	fmt.Println("==============================================================================")

	tests := []func() TestResult{
		runTest1InitialElectionAndAgreement,
		runTest2LeaderCrashAndFailover,
		runTest3NetworkPartitionAndRollback,
		runTest4UnreliableNetwork,
		runTest5LogCompactionAndInstallSnapshot,
		runTest6SafetyInvariantsChurnStress,
		runTest7PreVoteAndLinearizableReadIndex,
	}

	suiteStart := time.Now()
	passed := 0
	for _, fn := range tests {
		res := fn()
		status := "FAIL"
		if res.Passed {
			status = "PASS"
			passed++
		}
		fmt.Printf("[%s] %-64s (%6.2fs)\n", status, res.Name, res.Duration.Seconds())
		fmt.Printf("       -> %s\n", res.Details)
	}

	fmt.Println("------------------------------------------------------------------------------")
	fmt.Printf("Result: %d/%d scenarios passed in %.2fs (Election Safety, Log Matching & State Machine Safety verified)\n",
		passed, len(tests), time.Since(suiteStart).Seconds())
	if passed != len(tests) {
		panic("one or more Raft verification tests failed")
	}
}
