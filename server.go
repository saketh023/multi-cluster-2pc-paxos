// server.go - Paxos node server implementation -- Final Commit
package main

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"net"
	"sort"
	"strings"
	"sync"
	"time"

	pb "paxos-banking/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// CommittedLogEntry represents a committed transaction in the log
type CommittedLogEntry struct {
	SequenceNumber int32
	Sender         string
	Receiver       string
	Amount         int32
	Timestamp      int64
	ClientId       string
}

// NewViewHistoryEntry represents a NEW-VIEW message for tracking view changes
type NewViewHistoryEntry struct {
	Ballot     *pb.BallotNumber
	LeaderID   int32
	AcceptLog  []*pb.AcceptLogEntry
	ReceivedAt time.Time
}

// NodeState represents the current state of a Paxos node
type NodeState struct {
	NodeID           int
	IsLeader         bool
	IsActive         bool
	CurrentLeaderID  int // Track who the current leader is
	CurrentBallot    *pb.BallotNumber
	PromisedBallot   *pb.BallotNumber
	AcceptedBallot   *pb.BallotNumber
	AcceptedValue    *pb.ClientRequest
	SequenceNumber   int
	AcceptLog        []*pb.AcceptLogEntry
	CommittedLog     []CommittedLogEntry   // Committed log in order
	NewViewHistory   []NewViewHistoryEntry // NEW-VIEW messages received/sent
	LastExecutedSeq  int32                 // Last executed sequence number
	ExecutedRequests map[string]int64
	ClientBalances   map[string]int
	PendingRequests  []*pb.ClientRequest
	Nodes            map[int]string
	mu               sync.RWMutex

	// Leader election and timeout fields
	LastHeartbeat       time.Time                  // Last time heard from leader
	LeaderTimeout       time.Duration              // Timeout duration
	PrepareTimeout      time.Duration              // Time to wait before sending PREPARE
	LastPrepareReceived time.Time                  // Last time received a PREPARE message
	ElectionInProgress  bool                       // Whether election is currently happening
	ReceivedPrepares    map[int]*pb.PrepareMessage // Buffered PREPARE messages
	TimerRunning        bool                       // Whether failure detection timer is active
	timerStopChan       chan bool                  // Channel to stop the timer
}

// PaxosServer implements the PaxosNode service
type PaxosServer struct {
	pb.UnimplementedPaxosNodeServer
	state               *NodeState
	TransactionExecutor func(*pb.ClientRequest) string // Callback for transaction execution
}

// NewPaxosServer creates a new Paxos server instance
func NewPaxosServer(nodeID int, nodes map[int]string, isActive bool) *PaxosServer {
	fmt.Printf("[Node %d] Creating new Paxos server\n", nodeID)

	// Leader Detection timeout: 2s to detect crashed leader
	// Election Coordination: 500ms to prevent simultaneous elections
	leaderTimeout := 2 * time.Second

	state := &NodeState{
		NodeID:              nodeID,
		IsLeader:            false,
		IsActive:            isActive,
		CurrentLeaderID:     1, // Default to node 1 as initial leader
		CurrentBallot:       &pb.BallotNumber{Number: 0, NodeId: int32(nodeID)},
		PromisedBallot:      &pb.BallotNumber{Number: 0, NodeId: 0},
		AcceptedBallot:      &pb.BallotNumber{Number: 0, NodeId: 0},
		SequenceNumber:      1,
		AcceptLog:           make([]*pb.AcceptLogEntry, 0),
		CommittedLog:        make([]CommittedLogEntry, 0),
		NewViewHistory:      make([]NewViewHistoryEntry, 0),
		LastExecutedSeq:     0,
		ExecutedRequests:    make(map[string]int64),
		ClientBalances:      make(map[string]int),
		PendingRequests:     make([]*pb.ClientRequest, 0),
		Nodes:               nodes,
		LastHeartbeat:       time.Now(),
		LeaderTimeout:       leaderTimeout,          // 2s Leader Detection timeout
		PrepareTimeout:      500 * time.Millisecond, // 500ms Election Coordination timeout
		LastPrepareReceived: time.Time{},
		ElectionInProgress:  false,
		ReceivedPrepares:    make(map[int]*pb.PrepareMessage),
		TimerRunning:        false,
		timerStopChan:       make(chan bool, 1),
	}

	// Calculate and display consensus parameters
	totalNodes := len(nodes)
	majority := totalNodes/2 + 1
	maxFaults := totalNodes - majority
	logPrintf("[Node %d] Creating new Paxos server\n", nodeID)
	logPrintf("[Node %d] Server created: %d nodes, majority=%d, can tolerate %d failures\n",
		nodeID, totalNodes, majority, maxFaults)

	server := &PaxosServer{state: state}

	// Note: Timer is NOT started here. It starts when first message is received
	// or when first request arrives (request-based timer strategy)

	return server
}

// startFailureDetectionTimer monitors leader heartbeats and initiates election on timeout
func (s *PaxosServer) startFailureDetectionTimer() {
	s.state.mu.Lock()
	if s.state.TimerRunning {
		s.state.mu.Unlock()
		return
	}
	s.state.TimerRunning = true
	s.state.LastHeartbeat = time.Now()
	// Leader Detection timeout: 2s to detect crashed leader
	s.state.LeaderTimeout = 2 * time.Second
	fmt.Printf("[Node %d] Starting request-based failure detection timer (timeout: %v)\n",
		s.state.NodeID, s.state.LeaderTimeout)
	s.state.mu.Unlock()

	s.runFailureDetectionLoop()
}

// startFailureDetectionTimerNoCheck is called when TimerRunning flag is already set (to prevent TOCTOU race)
func (s *PaxosServer) startFailureDetectionTimerNoCheck() {
	s.state.mu.Lock()
	s.state.LastHeartbeat = time.Now()
	// Leader Detection timeout: 2s to detect crashed leader
	s.state.LeaderTimeout = 2 * time.Second
	fmt.Printf("[Node %d] Starting request-based failure detection timer (timeout: %v)\n",
		s.state.NodeID, s.state.LeaderTimeout)
	s.state.mu.Unlock()

	s.runFailureDetectionLoop()
}

// runFailureDetectionLoop is the main timer loop (extracted for reuse)
func (s *PaxosServer) runFailureDetectionLoop() {

	ticker := time.NewTicker(100 * time.Millisecond) // Polling: 100ms background monitoring
	defer ticker.Stop()

	for {
		select {
		case <-s.state.timerStopChan:
			fmt.Printf("[Node %d] Stopping failure detection timer\n", s.state.NodeID)
			s.state.mu.Lock()
			s.state.TimerRunning = false
			s.state.mu.Unlock()
			return

		case <-ticker.C:
			s.state.mu.Lock()

			// Stop timer if we became leader (leaders don't need failure detection)
			if s.state.IsLeader {
				fmt.Printf("[Node %d] Became leader, stopping failure detection timer\n", s.state.NodeID)
				s.state.TimerRunning = false
				s.state.mu.Unlock()
				return
			}

			// Skip if not active or election in progress
			if !s.state.IsActive || s.state.ElectionInProgress {
				s.state.mu.Unlock()
				continue
			}

			elapsed := time.Since(s.state.LastHeartbeat)

			// Check if timeout expired (leader actually failed)
			if elapsed > s.state.LeaderTimeout {
				fmt.Printf("[Node %d]  LEADER TIMEOUT DETECTED! (%.2fs since last message)\n",
					s.state.NodeID, elapsed.Seconds())

				// Check if we recently received a PREPARE message (another election in progress)
				timeSinceLastPrepare := time.Since(s.state.LastPrepareReceived)
				if !s.state.LastPrepareReceived.IsZero() && timeSinceLastPrepare < s.state.PrepareTimeout {
					fmt.Printf("[Node %d] Recently received PREPARE (%.2fs ago), another election in progress\n",
						s.state.NodeID, timeSinceLastPrepare.Seconds())
					s.state.mu.Unlock()
					continue
				}

				// Initiate leader election
				fmt.Printf("[Node %d] Initiating leader election\n", s.state.NodeID)
				s.state.ElectionInProgress = true
				s.state.mu.Unlock()

				go s.initiateLeaderElection()
				return // Stop this timer, election will restart it if needed
			}

			s.state.mu.Unlock()
		}
	}
}

// resetHeartbeat resets the leader heartbeat timer
func (s *PaxosServer) resetHeartbeat() {
	s.state.mu.Lock()
	defer s.state.mu.Unlock()
	s.state.LastHeartbeat = time.Now()
}

// initiateLeaderElection starts the leader election process
func (s *PaxosServer) initiateLeaderElection() {
	s.state.mu.Lock()

	// Check if node is still active - if not, abort election
	if !s.state.IsActive {
		fmt.Printf("[Node %d] Node inactive, aborting leader election\n", s.state.NodeID)
		s.state.mu.Unlock()
		return
	}

	// Check if election is already in progress - prevent concurrent elections
	if s.state.ElectionInProgress {
		fmt.Printf("[Node %d] Election already in progress, skipping\n", s.state.NodeID)
		s.state.mu.Unlock()
		return
	}

	// Mark election in progress immediately to prevent concurrent elections
	s.state.ElectionInProgress = true

	// Increment ballot number for new election
	s.state.CurrentBallot.Number++
	newBallot := &pb.BallotNumber{
		Number: s.state.CurrentBallot.Number,
		NodeId: int32(s.state.NodeID),
	}

	fmt.Printf("[Node %d] Starting election with ballot (%d,%d)\n",
		s.state.NodeID, newBallot.Number, newBallot.NodeId)

	s.state.mu.Unlock()

	// Broadcast PREPARE to all nodes
	prepareMsg := &pb.PrepareMessage{
		Ballot: newBallot,
		NodeId: int32(s.state.NodeID),
	}

	promiseCount := 0
	var promises []*pb.AckMessage
	promiseChan := make(chan *pb.AckMessage, len(s.state.Nodes))

	// Send PREPARE to all nodes (including self)
	for nodeID, address := range s.state.Nodes {
		go func(nid int, addr string) {
			if nid == s.state.NodeID {
				// Send to self
				ctx := context.Background()
				ack, err := s.SendPrepare(ctx, prepareMsg)
				if err == nil {
					promiseChan <- ack
				} else {
					promiseChan <- nil
				}
				return
			}

			// Connect to other nodes
			conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				promiseChan <- nil
				return
			}
			defer conn.Close()

			client := pb.NewPaxosNodeClient(conn)
			ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second) // RPC Communication: 1s
			defer cancel()

			ack, err := client.SendPrepare(ctx, prepareMsg)
			if err != nil {
				promiseChan <- nil
			} else {
				promiseChan <- ack
			}
		}(nodeID, address)
	}

	// Wait for responses
	for i := 0; i < len(s.state.Nodes); i++ {
		ack := <-promiseChan
		if ack != nil {
			promiseCount++
			promises = append(promises, ack)
			fmt.Printf("[Node %d] Received PROMISE from node %d (%d/%d)\n",
				s.state.NodeID, ack.NodeId, promiseCount, len(s.state.Nodes))
		}
	}

	// Check if we got majority
	majority := len(s.state.Nodes)/2 + 1
	if promiseCount < majority {
		fmt.Printf("[Node %d] Election failed: only got %d promises, need %d\n",
			s.state.NodeID, promiseCount, majority)
		s.state.mu.Lock()
		s.state.ElectionInProgress = false
		isActive := s.state.IsActive
		isLeader := s.state.IsLeader
		s.state.mu.Unlock()

		// Restart failure detection timer if still a follower
		if isActive && !isLeader {
			go s.startFailureDetectionTimer()
		}
		return
	}

	fmt.Printf("[Node %d] Election successful! Got %d promises (majority: %d)\n",
		s.state.NodeID, promiseCount, majority)

	// Become the new leader
	s.becomeLeader(newBallot, promises)
}

// becomeLeader processes promise messages and becomes the leader
func (s *PaxosServer) becomeLeader(ballot *pb.BallotNumber, promises []*pb.AckMessage) {
	s.state.mu.Lock()
	s.state.IsLeader = true
	s.state.CurrentLeaderID = s.state.NodeID // I am the leader now
	s.state.CurrentBallot = ballot
	s.state.ElectionInProgress = false

	// Stop failure detection timer if running (leaders don't need it)
	if s.state.TimerRunning {
		s.state.timerStopChan <- true
	}

	fmt.Printf("[Node %d] 👑 Became the NEW LEADER with ballot (%d,%d)\n",
		s.state.NodeID, ballot.Number, ballot.NodeId)
	s.state.mu.Unlock()

	// Aggregate AcceptLog from all promises
	acceptLogMap := make(map[int32]*pb.AcceptLogEntry) // seq -> highest ballot entry
	maxSeq := int32(0)

	for _, promise := range promises {
		for _, entry := range promise.AcceptLog {
			if entry.AcceptSeq > maxSeq {
				maxSeq = entry.AcceptSeq
			}

			// Keep entry with highest ballot for each sequence number
			if existing, exists := acceptLogMap[entry.AcceptSeq]; exists {
				if s.compareBallots(entry.AcceptNum, existing.AcceptNum) > 0 {
					acceptLogMap[entry.AcceptSeq] = entry
				}
			} else {
				acceptLogMap[entry.AcceptSeq] = entry
			}
		}
	}

	fmt.Printf("[Node %d] Aggregated AcceptLog: %d unique sequences (max seq: %d)\n",
		s.state.NodeID, len(acceptLogMap), maxSeq)

	// Build NEW-VIEW message with no-op insertions for missing sequences
	var newViewAcceptLog []*pb.AcceptLogEntry
	for seq := int32(1); seq <= maxSeq; seq++ {
		if entry, exists := acceptLogMap[seq]; exists {
			// Use existing entry but update ballot to current
			newEntry := &pb.AcceptLogEntry{
				AcceptNum: ballot,
				AcceptSeq: seq,
				AcceptVal: entry.AcceptVal,
			}
			newViewAcceptLog = append(newViewAcceptLog, newEntry)
			fmt.Printf("[Node %d] NEW-VIEW seq %d: existing transaction\n", s.state.NodeID, seq)
		} else {
			// Insert no-op for missing sequence
			noOpRequest := &pb.ClientRequest{
				Transaction: &pb.Transaction{
					Sender:   "NO-OP",
					Receiver: "NO-OP",
					Amount:   0,
				},
				Timestamp:   time.Now().UnixMilli(),
				ClientId:    "NO-OP",
				RequestType: "NO-OP",
			}
			newEntry := &pb.AcceptLogEntry{
				AcceptNum: ballot,
				AcceptSeq: seq,
				AcceptVal: noOpRequest,
			}
			newViewAcceptLog = append(newViewAcceptLog, newEntry)
			fmt.Printf("[Node %d] NEW-VIEW seq %d: NO-OP inserted\n", s.state.NodeID, seq)
		}
	}

	// Update sequence number to continue after max
	s.state.mu.Lock()
	if maxSeq >= int32(s.state.SequenceNumber) {
		s.state.SequenceNumber = int(maxSeq) + 1
	}
	s.state.mu.Unlock()

	// Broadcast NEW-VIEW message
	fmt.Printf("[Node %d] Broadcasting NEW-VIEW with %d entries\n", s.state.NodeID, len(newViewAcceptLog))
	s.broadcastNewView(ballot, newViewAcceptLog)
}

// broadcastNewView sends NEW-VIEW message to all nodes and waits for ACCEPTED responses
func (s *PaxosServer) broadcastNewView(ballot *pb.BallotNumber, acceptLog []*pb.AcceptLogEntry) {
	newViewMsg := &pb.NewViewMessage{
		Ballot:    ballot,
		AcceptLog: acceptLog,
		NodeId:    int32(s.state.NodeID),
	}

	// Record NEW-VIEW in history (leader sending it)
	s.state.mu.Lock()
	newViewEntry := NewViewHistoryEntry{
		Ballot:     ballot,
		LeaderID:   int32(s.state.NodeID),
		AcceptLog:  acceptLog,
		ReceivedAt: time.Now(),
	}
	s.state.NewViewHistory = append(s.state.NewViewHistory, newViewEntry)
	s.state.mu.Unlock()

	// Send NEW-VIEW to all nodes
	for nodeID, address := range s.state.Nodes {
		go func(nid int, addr string) {
			if nid == s.state.NodeID {
				ctx := context.Background()
				s.SendNewView(ctx, newViewMsg)
				return
			}

			conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				return
			}
			defer conn.Close()

			client := pb.NewPaxosNodeClient(conn)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second) // RPC Communication: 2s
			defer cancel()

			client.SendNewView(ctx, newViewMsg)
		}(nodeID, address)
	}

	// For each entry in NEW-VIEW, run the accept commit protocol
	for _, entry := range acceptLog {
		fmt.Printf("[Node %d] Processing NEW-VIEW entry seq %d\n", s.state.NodeID, entry.AcceptSeq)

		// Broadcast ACCEPT to all nodes
		acceptedCount := s.broadcastAccept(ballot, entry.AcceptSeq, entry.AcceptVal)

		majority := len(s.state.Nodes)/2 + 1
		if acceptedCount >= majority {
			fmt.Printf("[Node %d] Got majority (%d/%d) for seq %d, executing and committing\n",
				s.state.NodeID, acceptedCount, majority, entry.AcceptSeq)

			// Leader executes the transaction after getting majority
			s.state.mu.Lock()

			// Check if this is NO-OP
			isNoOp := entry.AcceptVal.RequestType == "NO-OP" || entry.AcceptVal.ClientId == "NO-OP"

			if !isNoOp {
				// Check if already executed (avoid re-execution)
				alreadyExecuted := false
				if lastTimestamp, exists := s.state.ExecutedRequests[entry.AcceptVal.ClientId]; exists &&
					entry.AcceptVal.Timestamp <= lastTimestamp {
					alreadyExecuted = true
					fmt.Printf("[Node %d] Seq %d already executed, skipping\n", s.state.NodeID, entry.AcceptSeq)
				}

				if !alreadyExecuted {
					// Add to committed log
					logEntry := CommittedLogEntry{
						SequenceNumber: entry.AcceptSeq,
						Sender:         entry.AcceptVal.Transaction.Sender,
						Receiver:       entry.AcceptVal.Transaction.Receiver,
						Amount:         entry.AcceptVal.Transaction.Amount,
						Timestamp:      entry.AcceptVal.Timestamp,
						ClientId:       entry.AcceptVal.ClientId,
					}
					s.state.CommittedLog = append(s.state.CommittedLog, logEntry)

					// Execute transaction
					result := s.executeTransaction(entry.AcceptVal)
					fmt.Printf("[Node %d] Leader executed NEW-VIEW seq %d: %s\n",
						s.state.NodeID, entry.AcceptSeq, result)
				}
			} else {
				fmt.Printf("[Node %d] Seq %d is NO-OP, skipping execution\n", s.state.NodeID, entry.AcceptSeq)
			}

			// Update last executed sequence
			if entry.AcceptSeq > s.state.LastExecutedSeq {
				s.state.LastExecutedSeq = entry.AcceptSeq
			}

			s.state.mu.Unlock()

			// Broadcast COMMIT to all backup nodes (they will execute)
			s.broadcastCommit(ballot, entry.AcceptSeq, entry.AcceptVal)
		} else {
			fmt.Printf("[Node %d] WARNING: Failed to get majority for seq %d (got %d, need %d)\n",
				s.state.NodeID, entry.AcceptSeq, acceptedCount, majority)
		}

		time.Sleep(10 * time.Millisecond) // Coordination Delay: 10ms between entries (optimized)
	}

	fmt.Printf("[Node %d] NEW-VIEW processing complete, ready for new transactions\n", s.state.NodeID)
}

// SendPrepare handles PREPARE messages for leader election
func (s *PaxosServer) SendPrepare(ctx context.Context, req *pb.PrepareMessage) (*pb.AckMessage, error) {
	s.state.mu.Lock()
	defer s.state.mu.Unlock()

	if !s.state.IsActive {
		return nil, fmt.Errorf("node is inactive")
	}

	fmt.Printf("[Node %d] Received PREPARE from node %d, ballot (%d,%d)\n",
		s.state.NodeID, req.NodeId, req.Ballot.Number, req.Ballot.NodeId)

	// Record when we received this PREPARE (for PrepareTimeout logic)
	s.state.LastPrepareReceived = time.Now()
	s.state.ReceivedPrepares[int(req.NodeId)] = req

	if s.compareBallots(req.Ballot, s.state.PromisedBallot) > 0 {
		fmt.Printf("[Node %d] Accepting PREPARE, updating promised ballot\n", s.state.NodeID)
		s.state.PromisedBallot = req.Ballot

		// Track if we were leader before stepping down
		wasLeader := s.state.IsLeader

		// If we were leader, step down (higher ballot seen)
		if s.state.IsLeader {
			fmt.Printf("[Node %d] Stepping down as leader due to higher ballot PREPARE\n", s.state.NodeID)
			s.state.IsLeader = false
		}

		// Clear election in progress flag (this election supersedes ours)
		s.state.ElectionInProgress = false

		response := &pb.AckMessage{
			Ballot:    req.Ballot,
			AcceptLog: s.state.AcceptLog,
			NodeId:    int32(s.state.NodeID),
		}

		fmt.Printf("[Node %d] Sending ACK with %d log entries\n", s.state.NodeID, len(s.state.AcceptLog))

		// If we stepped down from leader, wait before starting new timer to avoid election wars
		// Use randomized backoff to prevent nodes from competing immediately
		if wasLeader {
			// Random backoff between 500ms-1000ms to break symmetry
			backoffMs := 500 + rand.Intn(500)
			fmt.Printf("[Node %d] Stepped down from leader, waiting %dms before monitoring\n", s.state.NodeID, backoffMs)
			s.state.mu.Unlock()
			go func() {
				time.Sleep(time.Duration(backoffMs) * time.Millisecond)
				s.startFailureDetectionTimer()
			}()
			s.state.mu.Lock()
		}

		return response, nil
	}

	fmt.Printf("[Node %d] Rejecting PREPARE, ballot too low\n", s.state.NodeID)
	return nil, fmt.Errorf("ballot number too low")
}

// SendAccept handles ACCEPT messages for value proposal
func (s *PaxosServer) SendAccept(ctx context.Context, req *pb.AcceptMessage) (*pb.AcceptedMessage, error) {
	s.state.mu.Lock()

	if !s.state.IsActive {
		s.state.mu.Unlock()
		return nil, fmt.Errorf("node is inactive")
	}

	// Reset heartbeat - received message from leader
	s.state.LastHeartbeat = time.Now()

	// Start timer only if we're a follower (not leader) and timer not already running
	// IMPORTANT: Leaders should NEVER start failure detection timers
	// Set TimerRunning flag BEFORE starting goroutine to prevent TOCTOU race
	if !s.state.IsLeader && !s.state.TimerRunning {
		s.state.TimerRunning = true
		s.state.mu.Unlock()
		go s.startFailureDetectionTimerNoCheck()
		s.state.mu.Lock()
	}

	// Update current leader (the one sending ACCEPT messages)
	s.state.CurrentLeaderID = int(req.NodeId)

	fmt.Printf("[Node %d] Received ACCEPT from node %d (leader) for seq %d\n",
		s.state.NodeID, req.NodeId, req.SequenceNumber)

	s.state.mu.Unlock()
	s.state.mu.Lock()
	defer s.state.mu.Unlock()

	if s.compareBallots(req.Ballot, s.state.PromisedBallot) >= 0 {
		fmt.Printf("[Node %d] Accepting ACCEPT message for seq %d\n", s.state.NodeID, req.SequenceNumber)

		s.state.AcceptedBallot = req.Ballot
		s.state.AcceptedValue = req.ClientRequest

		entry := &pb.AcceptLogEntry{
			AcceptNum: req.Ballot,
			AcceptSeq: req.SequenceNumber,
			AcceptVal: req.ClientRequest,
			Phase:     req.Phase, // Store 2PC phase information
		}
		s.state.AcceptLog = append(s.state.AcceptLog, entry)

		response := &pb.AcceptedMessage{
			Ballot:         req.Ballot,
			SequenceNumber: req.SequenceNumber,
			ClientRequest:  req.ClientRequest,
			NodeId:         int32(s.state.NodeID),
		}

		fmt.Printf("[Node %d] Sending ACCEPTED for seq %d\n", s.state.NodeID, req.SequenceNumber)
		return response, nil
	}

	fmt.Printf("[Node %d] Rejecting ACCEPT, ballot too low\n", s.state.NodeID)
	return nil, fmt.Errorf("ballot number too low")
}

// SendCommit handles COMMIT messages for value commitment
func (s *PaxosServer) SendCommit(ctx context.Context, req *pb.CommitMessage) (*pb.Response, error) {
	s.state.mu.Lock()

	if !s.state.IsActive {
		s.state.mu.Unlock()
		return &pb.Response{Success: false, Message: "node inactive"}, nil
	}

	// Reset heartbeat - received message from leader
	s.state.LastHeartbeat = time.Now()

	fmt.Printf("[Node %d] Received COMMIT from node %d for seq %d\n",
		s.state.NodeID, req.NodeId, req.SequenceNumber)

	// Start timer only if we're a follower (not leader) and timer not already running
	// IMPORTANT: Leaders should NEVER start failure detection timers
	// Set TimerRunning flag BEFORE starting goroutine to prevent TOCTOU race
	if !s.state.IsLeader && !s.state.TimerRunning {
		s.state.TimerRunning = true
		s.state.mu.Unlock()
		go s.startFailureDetectionTimerNoCheck()
		s.state.mu.Lock()
	}

	s.state.mu.Unlock()
	s.state.mu.Lock()
	defer s.state.mu.Unlock()

	// Check if this is a NO-OP
	if req.ClientRequest.RequestType == "NO-OP" || req.ClientRequest.ClientId == "NO-OP" {
		fmt.Printf("[Node %d] NO-OP for seq %d, skipping execution\n", s.state.NodeID, req.SequenceNumber)

		// Update last executed sequence number even for NO-OP
		if req.SequenceNumber > s.state.LastExecutedSeq {
			s.state.LastExecutedSeq = req.SequenceNumber
		}

		return &pb.Response{Success: true, Message: "no-op committed"}, nil
	}

	// Check if this is a 2PC phase
	if req.Phase == "P" || req.Phase == "C" || req.Phase == "A" {
		// For PREPARE phase (P), execute partial transaction (sender or receiver only based on cluster)
		// For COMMIT (C) and ABORT (A) phases, skip execution (already done in PREPARE)
		if req.Phase == "C" || req.Phase == "A" {
			fmt.Printf("[Node %d] 2PC %s phase for seq %d, skipping execution (already done in PREPARE)\n",
				s.state.NodeID, req.Phase, req.SequenceNumber)

			// Update last executed sequence number
			if req.SequenceNumber > s.state.LastExecutedSeq {
				s.state.LastExecutedSeq = req.SequenceNumber
			}

			return &pb.Response{Success: true, Message: "2pc phase committed"}, nil
		}

		// PREPARE phase - mark as 2PC so executeTransaction knows to handle partially
		fmt.Printf("[Node %d] 2PC PREPARE phase for seq %d, executing partial transaction\n",
			s.state.NodeID, req.SequenceNumber)
	}

	// Check if this transaction was already executed (prevent duplicate execution)
	if lastTimestamp, exists := s.state.ExecutedRequests[req.ClientRequest.ClientId]; exists &&
		req.ClientRequest.Timestamp <= lastTimestamp {
		fmt.Printf("[Node %d] Transaction seq %d already executed (client %s, timestamp %d), skipping re-execution\n",
			s.state.NodeID, req.SequenceNumber, req.ClientRequest.ClientId, req.ClientRequest.Timestamp)

		// Still update sequence number if needed
		if req.SequenceNumber > s.state.LastExecutedSeq {
			s.state.LastExecutedSeq = req.SequenceNumber
		}

		return &pb.Response{Success: true, Message: "already committed"}, nil
	}

	// Add to structured committed log
	logEntry := CommittedLogEntry{
		SequenceNumber: req.SequenceNumber,
		Sender:         req.ClientRequest.Transaction.Sender,
		Receiver:       req.ClientRequest.Transaction.Receiver,
		Amount:         req.ClientRequest.Transaction.Amount,
		Timestamp:      req.ClientRequest.Timestamp,
		ClientId:       req.ClientRequest.ClientId,
	}
	s.state.CommittedLog = append(s.state.CommittedLog, logEntry)

	// Execute the transaction
	result := s.executeTransaction(req.ClientRequest)

	// Update last executed sequence number
	if req.SequenceNumber > s.state.LastExecutedSeq {
		s.state.LastExecutedSeq = req.SequenceNumber
	}

	fmt.Printf("[Node %d] Transaction committed and executed: %s (seq=%d)\n",
		s.state.NodeID, result, req.SequenceNumber)
	return &pb.Response{Success: true, Message: "committed"}, nil
}

// SendNewView handles NEW-VIEW messages for leader changes
func (s *PaxosServer) SendNewView(ctx context.Context, req *pb.NewViewMessage) (*pb.Response, error) {
	s.state.mu.Lock()

	fmt.Printf("[Node %d] Received NEW-VIEW from node %d with ballot (%d,%d) containing %d entries\n",
		s.state.NodeID, req.NodeId, req.Ballot.Number, req.Ballot.NodeId, len(req.AcceptLog))

	if !s.state.IsActive {
		s.state.mu.Unlock()
		return &pb.Response{Success: false, Message: "node inactive"}, nil
	}

	// Reset heartbeat - new leader is active
	s.state.LastHeartbeat = time.Now()
	s.state.ElectionInProgress = false

	// If we were leader, step down (another node became leader)
	if s.state.IsLeader && int(req.Ballot.NodeId) != s.state.NodeID {
		fmt.Printf("[Node %d] Stepping down as leader, node %d is new leader\n",
			s.state.NodeID, req.Ballot.NodeId)
		s.state.IsLeader = false

		// Stop timer if running (we were leader, now we're follower)
		if s.state.TimerRunning {
			s.state.timerStopChan <- true
		}
	}

	// Start timer ONLY if:
	// 1. We are NOT the leader (followers need to monitor leader)
	// 2. This NEW-VIEW is from a DIFFERENT node (not self-sent)
	// 3. Timer is not already running
	// IMPORTANT: Leaders processing their own NEW-VIEW should NEVER start timers
	// Set TimerRunning flag BEFORE starting goroutine to prevent TOCTOU race
	if !s.state.IsLeader && int(req.NodeId) != s.state.NodeID && !s.state.TimerRunning {
		s.state.TimerRunning = true
		s.state.mu.Unlock()
		go s.startFailureDetectionTimerNoCheck()
		s.state.mu.Lock()
	}

	// Update current leader information
	s.state.CurrentLeaderID = int(req.Ballot.NodeId)
	s.state.CurrentBallot = req.Ballot
	s.state.PromisedBallot = req.Ballot

	// Record NEW-VIEW in history (backup receiving it)
	// Only record if this is from a different node (no self sending)
	if int(req.NodeId) != s.state.NodeID {
		newViewEntry := NewViewHistoryEntry{
			Ballot:     req.Ballot,
			LeaderID:   req.NodeId,
			AcceptLog:  req.AcceptLog,
			ReceivedAt: time.Now(),
		}
		s.state.NewViewHistory = append(s.state.NewViewHistory, newViewEntry)
	}

	// Update AcceptLog with entries from NEW-VIEW
	// This ensures backup nodes have the complete view of accepted transactions
	for _, entry := range req.AcceptLog {
		// Check if we already have this entry
		found := false
		for i, existingEntry := range s.state.AcceptLog {
			if existingEntry.AcceptSeq == entry.AcceptSeq {
				// Update with higher ballot number
				if s.compareBallots(entry.AcceptNum, existingEntry.AcceptNum) > 0 {
					s.state.AcceptLog[i] = entry
				}
				found = true
				break
			}
		}
		if !found {
			s.state.AcceptLog = append(s.state.AcceptLog, entry)
		}
	}

	s.state.mu.Unlock()

	fmt.Printf("[Node %d] Processed NEW-VIEW, new leader is node %d. Following normal protocol for %d entries.\n",
		s.state.NodeID, s.state.CurrentLeaderID, len(req.AcceptLog))

	// NOTE: The leader will broadcast ACCEPT messages for each entry in NEW-VIEW via
	// broadcastAccept(), and backup nodes will respond with ACCEPTED messages through
	// the SendAccept() RPC handler. This implements the required behavior.
	//
	// The leader then waits for majority ACCEPTED, commits, executes, and broadcasts COMMIT.
	// Backup nodes will execute when they receive COMMIT messages via SendCommit().

	return &pb.Response{Success: true, Message: "new view processed"}, nil
}

// relayToLeader forwards a client request to the current leader
func (s *PaxosServer) relayToLeader(ctx context.Context, req *pb.ClientRequest, leaderID int, leaderAddress string) (*pb.ReplyMessage, error) {
	fmt.Printf("[Node %d] Relaying request to leader node %d\n", s.state.NodeID, leaderID)

	// Prevent self-relay loop: if we're trying to relay to ourselves, trigger election instead
	if leaderID == s.state.NodeID {
		fmt.Printf("[Node %d] ERROR: Attempted to relay to self, triggering election\n", s.state.NodeID)
		// Don't clear CurrentLeaderID to 0 - that causes invalid address lookups
		// Just trigger election and let the new leader update the leader ID
		go s.initiateLeaderElection()
		return nil, fmt.Errorf("relay to self detected - election triggered")
	}

	// Connect to leader
	conn, err := grpc.Dial(leaderAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		fmt.Printf("[Node %d] Failed to connect to leader: %v\n", s.state.NodeID, err)
		// Leader connection failed
		// Wait briefly before triggering election to allow NEW-VIEW messages to propagate
		go func() {
			time.Sleep(200 * time.Millisecond) // Small delay to allow NEW-VIEW propagation
			s.initiateLeaderElection()
		}()
		return nil, fmt.Errorf("failed to connect to leader: %v", err)
	}
	defer conn.Close()

	client := pb.NewPaxosNodeClient(conn)

	// RPC Communication: 5s timeout for relay
	relayCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Forward the request to the leader
	reply, err := client.HandleClientRequest(relayCtx, req)
	if err != nil {
		fmt.Printf("[Node %d] Leader relay failed: %v\n", s.state.NodeID, err)
		// Leader is inactive or relay failed
		// Wait briefly before triggering election to allow NEW-VIEW messages to propagate
		// from any election that might already be in progress
		go func() {
			time.Sleep(200 * time.Millisecond) // Small delay to allow NEW-VIEW propagation
			s.initiateLeaderElection()
		}()
		return nil, fmt.Errorf("leader relay failed: %v", err)
	}

	fmt.Printf("[Node %d] Successfully relayed request to leader, got reply\n", s.state.NodeID)
	return reply, nil
}

// triggerElectionIfNeeded checks if election should be triggered due to leader failure
func (s *PaxosServer) triggerElectionIfNeeded() {
	s.state.mu.Lock()
	defer s.state.mu.Unlock()

	// Don't trigger if already in progress or if we're already the leader
	if s.state.ElectionInProgress || s.state.IsLeader || !s.state.IsActive {
		return
	}

	// Check if we recently tried to trigger election (avoid spam)
	timeSinceLastPrepare := time.Since(s.state.LastPrepareReceived)
	if !s.state.LastPrepareReceived.IsZero() && timeSinceLastPrepare < s.state.PrepareTimeout {
		fmt.Printf("[Node %d] Recently received PREPARE, skipping election trigger\n", s.state.NodeID)
		return
	}

	// Mark election in progress and start election
	fmt.Printf("[Node %d] LEADER APPEARS INACTIVE, triggering election immediately\n", s.state.NodeID)
	s.state.ElectionInProgress = true

	go s.initiateLeaderElection()
}

// HandleClientRequest handles incoming transaction requests from clients
func (s *PaxosServer) HandleClientRequest(ctx context.Context, req *pb.ClientRequest) (*pb.ReplyMessage, error) {
	s.state.mu.Lock()

	if !s.state.IsActive {
		fmt.Printf("[Node %d] Inactive, rejecting request\n", s.state.NodeID)
		s.state.mu.Unlock()
		return nil, fmt.Errorf("node is inactive")
	}

	if !s.state.IsLeader {
		// Non-leader node: relay request to the current leader
		currentLeaderID := s.state.CurrentLeaderID

		// Check if we have a valid leader ID
		if currentLeaderID == 0 || currentLeaderID == s.state.NodeID {
			fmt.Printf("[Node %d] No valid leader (CurrentLeaderID=%d), triggering election\n",
				s.state.NodeID, currentLeaderID)
			s.state.mu.Unlock()
			// Wait briefly before triggering election to allow NEW-VIEW messages to propagate
			go func() {
				time.Sleep(200 * time.Millisecond) // Small delay to allow NEW-VIEW propagation
				s.initiateLeaderElection()
			}()
			return nil, fmt.Errorf("no valid leader - election triggered")
		}

		leaderAddress := s.state.Nodes[currentLeaderID]
		fmt.Printf("[Node %d] Not leader, relaying request to leader node %d at %s\n",
			s.state.NodeID, currentLeaderID, leaderAddress)
		s.state.mu.Unlock()

		// Forward to leader
		return s.relayToLeader(ctx, req, currentLeaderID, leaderAddress)
	}

	// Check if we need to catch up before processing this new transaction
	// This part ensures we process previous transactions first
	// Skip catch-up if we are the leader (can't catch up from ourselves)
	lastExecSeq := s.state.LastExecutedSeq
	nextSeqToProcess := s.state.SequenceNumber
	isLeader := s.state.IsLeader
	s.state.mu.Unlock()

	if !isLeader && int32(nextSeqToProcess) > lastExecSeq+1 {
		fmt.Printf("[Node %d] Gap detected (nextSeq=%d, lastExecSeq=%d) - catching up before processing new request\n",
			s.state.NodeID, nextSeqToProcess, lastExecSeq)
		if err := s.catchUpFromLeader(); err != nil {
			fmt.Printf("[Node %d] Warning: Failed to catch up: %v\n", s.state.NodeID, err)
		}
	} else if isLeader && int32(nextSeqToProcess) > lastExecSeq+1 {
		// Leader has a gap - this means we had failed consensus attempts
		// Reset sequence number back to continue from where we executed
		fmt.Printf("[Node %d] Leader has gap (nextSeq=%d, lastExecSeq=%d) - resetting sequence number\n",
			s.state.NodeID, nextSeqToProcess, lastExecSeq)
		s.state.mu.Lock()
		s.state.SequenceNumber = int(lastExecSeq) + 1
		s.state.mu.Unlock()
	}

	s.state.mu.Lock()
	fmt.Printf("[Node %d] Processing as leader - Starting Paxos protocol\n", s.state.NodeID)

	// Early quorum check: Verify we have enough active nodes to reach majority
	activeCount := s.countActiveNodesInCluster()
	majorityNeeded := len(s.state.Nodes)/2 + 1
	if activeCount < majorityNeeded {
		fmt.Printf("[Node %d] Insufficient active nodes for quorum: %d active, need %d\n",
			s.state.NodeID, activeCount, majorityNeeded)
		s.state.mu.Unlock()
		return nil, fmt.Errorf("insufficient active nodes for quorum: %d/%d", activeCount, len(s.state.Nodes))
	}

	// Get current sequence number and increment it
	currentSeq := s.state.SequenceNumber
	s.state.SequenceNumber++
	ballot := s.state.CurrentBallot

	s.state.mu.Unlock()

	// Phase 1: Broadcast ACCEPT message to all nodes (including self)
	fmt.Printf("[Node %d] Phase 1: Broadcasting ACCEPT message for seq %d\n", s.state.NodeID, currentSeq)
	acceptedCount := s.broadcastAccept(ballot, int32(currentSeq), req)

	// Check if we received majority (f+1) ACCEPTED responses
	// For 5 nodes: majority = (5/2)+1 = 2+1 = 3
	majority := len(s.state.Nodes)/2 + 1
	if acceptedCount < majority {
		fmt.Printf("[Node %d] Failed to get majority ACCEPTED responses (got %d, need %d)\n",
			s.state.NodeID, acceptedCount, majority)
		// Decrement sequence number since we failed to commit this transaction
		s.state.mu.Lock()
		s.state.SequenceNumber--
		s.state.mu.Unlock()
		return nil, fmt.Errorf("failed to reach consensus")
	}

	fmt.Printf("[Node %d] Received majority (%d) ACCEPTED responses for seq %d\n",
		s.state.NodeID, acceptedCount, currentSeq)

	// Leader executes the transaction immediately after consensus (per spec)
	s.state.mu.Lock()

	// Check if already executed
	alreadyExecuted := false
	if lastTimestamp, exists := s.state.ExecutedRequests[req.ClientId]; exists && req.Timestamp <= lastTimestamp {
		fmt.Printf("[Node %d] Transaction already executed, skipping\n", s.state.NodeID)
		alreadyExecuted = true
	}

	var result string
	if !alreadyExecuted {
		// Add to committed log
		logEntry := CommittedLogEntry{
			SequenceNumber: int32(currentSeq),
			Sender:         req.Transaction.Sender,
			Receiver:       req.Transaction.Receiver,
			Amount:         req.Transaction.Amount,
			Timestamp:      req.Timestamp,
			ClientId:       req.ClientId,
		}
		s.state.CommittedLog = append(s.state.CommittedLog, logEntry)

		// Execute transaction
		result = s.executeTransaction(req)

		// Update last executed sequence
		if int32(currentSeq) > s.state.LastExecutedSeq {
			s.state.LastExecutedSeq = int32(currentSeq)
		}

		fmt.Printf("[Node %d] Leader executed transaction: %s (seq=%d)\n",
			s.state.NodeID, result, currentSeq)
	} else {
		result = "success"
	}

	s.state.mu.Unlock()

	// Phase 2: Broadcast COMMIT message to all nodes (backup nodes will execute)
	fmt.Printf("[Node %d] Phase 2: Broadcasting COMMIT message for seq %d\n", s.state.NodeID, currentSeq)
	s.broadcastCommit(ballot, int32(currentSeq), req)

	fmt.Printf("[Node %d] Transaction completed successfully\n", s.state.NodeID)
	return &pb.ReplyMessage{
		Ballot:    ballot,
		Timestamp: req.Timestamp,
		ClientId:  req.ClientId,
		Result:    result,
		LeaderId:  int32(s.state.NodeID),
	}, nil
}

// Ping handles health check requests
func (s *PaxosServer) Ping(ctx context.Context, req *pb.Empty) (*pb.Response, error) {
	status := "inactive"
	if s.state.IsActive {
		status = "active"
	}
	return &pb.Response{
		Success: s.state.IsActive,
		Message: fmt.Sprintf("Node %d is %s", s.state.NodeID, status),
	}, nil
}

// SetNodeStatus changes the active or inactive status of the node
func (s *PaxosServer) SetNodeStatus(ctx context.Context, req *pb.SetNodeStatusRequest) (*pb.Response, error) {
	s.state.mu.Lock()
	oldStatus := s.state.IsActive
	wasLeader := s.state.IsLeader
	s.state.IsActive = req.IsActive

	// If setting node to inactive and it was the leader, step down as leader
	if !req.IsActive && wasLeader {
		s.state.IsLeader = false
		fmt.Printf("[Node %d] Leader going inactive, stepping down from leader role\n", s.state.NodeID)
	}
	s.state.mu.Unlock()

	statusStr := "inactive"
	if req.IsActive {
		statusStr = "active"
		// Only catch up when transitioning from inactive to active (false -> true)
		if !oldStatus {
			fmt.Printf("[Node %d] Becoming active - will catch up asynchronously\n", s.state.NodeID)
			// Catch up asynchronously to avoid blocking the SetNodeStatus RPC
			go func() {
				fmt.Printf("[Node %d] Starting async catch-up from leader\n", s.state.NodeID)
				if err := s.catchUpFromLeader(); err != nil {
					fmt.Printf("[Node %d] Warning: Failed to catch up from leader: %v\n", s.state.NodeID, err)
				} else {
					fmt.Printf("[Node %d] Successfully caught up with leader\n", s.state.NodeID)
				}
			}()
		}

		// Note: Timer will start when first message/request is received (request-based)
		// This prevents unnecessary elections when no requests are being processed
	} else {
		// Stop timer when becoming inactive
		s.state.mu.Lock()
		if s.state.TimerRunning {
			select {
			case s.state.timerStopChan <- true:
			default:
			}
		}
		s.state.mu.Unlock()
	}

	fmt.Printf("[Node %d] Status changed: %t -> %t (%s)\n",
		s.state.NodeID, oldStatus, req.IsActive, statusStr)

	return &pb.Response{
		Success: true,
		Message: fmt.Sprintf("Node %d status set to %s", s.state.NodeID, statusStr),
	}, nil
}

// GetBalance returns the current balances of all clients
func (s *PaxosServer) GetBalance(ctx context.Context, req *pb.BalanceRequest) (*pb.BalanceResponse, error) {
	s.state.mu.RLock()
	defer s.state.mu.RUnlock()

	fmt.Printf("[Node %d] Received balance request\n", s.state.NodeID)

	balances := make(map[string]int32)
	for client, balance := range s.state.ClientBalances {
		balances[client] = int32(balance)
	}

	response := &pb.BalanceResponse{
		Balances: balances,
	}

	fmt.Printf("[Node %d] Sending balance response with %d clients\n", s.state.NodeID, len(balances))
	return response, nil
}

// GetLogs returns the current logs and state information
func (s *PaxosServer) GetLogs(ctx context.Context, req *pb.LogRequest) (*pb.LogResponse, error) {
	s.state.mu.RLock()
	defer s.state.mu.RUnlock()

	fmt.Printf("[Node %d] Received logs request\n", s.state.NodeID)

	var entries []*pb.LogEntry

	// Add accept log entries
	for _, acceptEntry := range s.state.AcceptLog {
		transactionInfo := fmt.Sprintf("%s->%s,%d",
			acceptEntry.AcceptVal.Transaction.Sender,
			acceptEntry.AcceptVal.Transaction.Receiver,
			acceptEntry.AcceptVal.Transaction.Amount)

		entry := &pb.LogEntry{
			SequenceNumber:  acceptEntry.AcceptSeq,
			TransactionInfo: transactionInfo,
			Status:          "ACCEPTED",
			Timestamp:       acceptEntry.AcceptVal.Timestamp,
		}
		entries = append(entries, entry)
	}

	// Add committed log entries
	for _, committedEntry := range s.state.CommittedLog {
		transactionInfo := fmt.Sprintf("%s->%s,%d",
			committedEntry.Sender,
			committedEntry.Receiver,
			committedEntry.Amount)

		entry := &pb.LogEntry{
			SequenceNumber:  committedEntry.SequenceNumber,
			TransactionInfo: transactionInfo,
			Status:          "COMMITTED",
			Timestamp:       committedEntry.Timestamp,
		}
		entries = append(entries, entry)
	}

	response := &pb.LogResponse{
		Entries:  entries,
		NodeId:   int32(s.state.NodeID),
		IsLeader: s.state.IsLeader,
		IsActive: s.state.IsActive,
	}

	fmt.Printf("[Node %d] Sending logs response with %d entries\n", s.state.NodeID, len(entries))
	return response, nil
}

// GetLeader returns the current leader information
func (s *PaxosServer) GetLeader(ctx context.Context, req *pb.GetLeaderRequest) (*pb.GetLeaderResponse, error) {
	s.state.mu.RLock()
	defer s.state.mu.RUnlock()

	// Inactive nodes should not respond
	if !s.state.IsActive {
		return nil, fmt.Errorf("node is inactive")
	}

	// Get the current leader ID
	leaderID := s.state.CurrentLeaderID
	if leaderID == 0 {
		leaderID = 1 // Default to node 1 if no leader known yet
	}

	// Get leader address
	leaderAddress := fmt.Sprintf("localhost:800%d", leaderID)

	response := &pb.GetLeaderResponse{
		LeaderId:      int32(leaderID),
		IsLeader:      s.state.IsLeader,
		IsActive:      s.state.IsActive,
		LeaderAddress: leaderAddress,
	}

	fmt.Printf("[Node %d] Leader query: Current leader is node %d\n", s.state.NodeID, leaderID)
	return response, nil
}

// GetNewViewHistory returns the history of NEW-VIEW messages for this node
func (s *PaxosServer) GetNewViewHistory(ctx context.Context, req *pb.GetNewViewHistoryRequest) (*pb.GetNewViewHistoryResponse, error) {
	s.state.mu.RLock()
	defer s.state.mu.RUnlock()

	// Convert internal history to protobuf format
	var pbEntries []*pb.NewViewHistoryEntry
	for _, entry := range s.state.NewViewHistory {
		pbEntry := &pb.NewViewHistoryEntry{
			Ballot:      entry.Ballot,
			LeaderId:    entry.LeaderID,
			AcceptLog:   entry.AcceptLog,
			TimestampMs: entry.ReceivedAt.UnixMilli(),
		}
		pbEntries = append(pbEntries, pbEntry)
	}

	response := &pb.GetNewViewHistoryResponse{
		Entries: pbEntries,
		NodeId:  int32(s.state.NodeID),
	}

	fmt.Printf("[Node %d] Returning %d NEW-VIEW history entries\n", s.state.NodeID, len(pbEntries))
	return response, nil
}

// GetStatus returns the status of a transaction for a given sequence number
// Status: A (Accepted), C (Committed), E (Executed), X (No Status)
func (s *PaxosServer) GetStatus(ctx context.Context, req *pb.GetStatusRequest) (*pb.GetStatusResponse, error) {
	s.state.mu.RLock()
	defer s.state.mu.RUnlock()

	sequenceNumber := req.SequenceNumber

	// Check if accepted (in AcceptLog)
	accepted := false
	var acceptEntry *pb.AcceptLogEntry
	for _, entry := range s.state.AcceptLog {
		if entry.AcceptSeq == sequenceNumber {
			accepted = true
			acceptEntry = entry
			break
		}
	}

	// Check if committed (in CommittedLog)
	committed := false
	var committedEntry *CommittedLogEntry
	for _, entry := range s.state.CommittedLog {
		if entry.SequenceNumber == sequenceNumber {
			committed = true
			committedEntry = &entry
			break
		}
	}

	// Check if executed (seq <= LastExecutedSeq)
	executed := sequenceNumber <= s.state.LastExecutedSeq

	// Determine status
	status := "X" // No Status
	if executed {
		status = "E" // Executed
	} else if committed {
		status = "C" // Committed
	} else if accepted {
		status = "A" // Accepted
	}

	// Build transaction info and response
	response := &pb.GetStatusResponse{
		NodeId: int32(s.state.NodeID),
		Status: status,
	}

	// Add transaction details if available
	if acceptEntry != nil {
		response.Ballot = acceptEntry.AcceptNum
		response.ClientId = acceptEntry.AcceptVal.ClientId
		response.Timestamp = acceptEntry.AcceptVal.Timestamp

		if acceptEntry.AcceptVal.RequestType == "NO-OP" || acceptEntry.AcceptVal.ClientId == "NO-OP" {
			response.TransactionInfo = "NO-OP"
		} else {
			response.TransactionInfo = fmt.Sprintf("%s→%s,%d",
				acceptEntry.AcceptVal.Transaction.Sender,
				acceptEntry.AcceptVal.Transaction.Receiver,
				acceptEntry.AcceptVal.Transaction.Amount)
		}
	} else if committedEntry != nil {
		response.ClientId = committedEntry.ClientId
		response.Timestamp = committedEntry.Timestamp
		response.TransactionInfo = fmt.Sprintf("%s→%s,%d",
			committedEntry.Sender,
			committedEntry.Receiver,
			committedEntry.Amount)
	}

	return response, nil
}

// GetCommittedLog returns the committed log for catch-up (only leader responds)
func (s *PaxosServer) GetCommittedLog(ctx context.Context, req *pb.Empty) (*pb.CommittedLogResponse, error) {
	s.state.mu.RLock()
	defer s.state.mu.RUnlock()

	if !s.state.IsLeader {
		return nil, fmt.Errorf("not the leader")
	}

	fmt.Printf("[Node %d] Received committed log request, sending %d entries\n",
		s.state.NodeID, len(s.state.CommittedLog))

	// Convert to protobuf format
	var logEntries []*pb.CommittedLogEntry
	for _, entry := range s.state.CommittedLog {
		pbEntry := &pb.CommittedLogEntry{
			SequenceNumber: entry.SequenceNumber,
			Sender:         entry.Sender,
			Receiver:       entry.Receiver,
			Amount:         entry.Amount,
			Timestamp:      entry.Timestamp,
			ClientId:       entry.ClientId,
		}
		logEntries = append(logEntries, pbEntry)
	}

	return &pb.CommittedLogResponse{
		Entries:         logEntries,
		LastExecutedSeq: s.state.LastExecutedSeq,
	}, nil
}

// catchUpFromLeader fetches committed log from leader and executes pending transactions
func (s *PaxosServer) catchUpFromLeader() error {
	// Get copy of nodes map while holding lock
	s.state.mu.RLock()
	nodesCopy := make(map[int]string)
	for k, v := range s.state.Nodes {
		nodesCopy[k] = v
	}
	myNodeID := s.state.NodeID
	s.state.mu.RUnlock()

	// Find the leader WITHOUT holding lock (to avoid deadlock during RPC calls)
	leaderFound := false
	var leaderAddress string
	var leaderID int

	for nodeID, address := range nodesCopy {
		if nodeID == myNodeID {
			continue
		}
		// Try to connect and check if it's the leader
		conn, err := grpc.Dial(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			continue
		}
		// IMPORTANT: Close connection immediately in loop, not with defer

		client := pb.NewPaxosNodeClient(conn)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second) // RPC Communication: 2s

		// Try to get committed log (only leader will respond)
		_, err = client.GetCommittedLog(ctx, &pb.Empty{})
		cancel()     // Cancel context immediately
		conn.Close() // Close connection immediately

		if err == nil {
			leaderFound = true
			leaderAddress = address
			leaderID = nodeID
			break
		}
	}

	if !leaderFound {
		return fmt.Errorf("no leader found for catch-up")
	}

	fmt.Printf("[Node %d] Found leader at node %d, requesting committed log\n",
		s.state.NodeID, leaderID)

	// Connect to leader and get committed log
	conn, err := grpc.Dial(leaderAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("failed to connect to leader: %v", err)
	}
	defer conn.Close()

	client := pb.NewPaxosNodeClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second) // Admin Operations: 5s
	defer cancel()

	response, err := client.GetCommittedLog(ctx, &pb.Empty{})
	if err != nil {
		return fmt.Errorf("failed to get committed log: %v", err)
	}

	s.state.mu.Lock()
	defer s.state.mu.Unlock()

	fmt.Printf("[Node %d] Received %d committed entries from leader, currently at seq %d\n",
		s.state.NodeID, len(response.Entries), s.state.LastExecutedSeq)

	// Execute missing transactions in order
	executedCount := 0
	for _, pbEntry := range response.Entries {
		// Skip if already executed
		if pbEntry.SequenceNumber <= s.state.LastExecutedSeq {
			continue
		}

		// Check if already executed by client ID and timestamp
		if lastTimestamp, exists := s.state.ExecutedRequests[pbEntry.ClientId]; exists && pbEntry.Timestamp <= lastTimestamp {
			continue
		}

		// Execute the transaction
		fmt.Printf("[Node %d] Catching up: executing seq %d (%s->%s,%d)\n",
			s.state.NodeID, pbEntry.SequenceNumber, pbEntry.Sender, pbEntry.Receiver, pbEntry.Amount)

		// Update balances
		sender := pbEntry.Sender
		receiver := pbEntry.Receiver
		amount := int(pbEntry.Amount)

		if s.state.ClientBalances[sender] >= amount {
			s.state.ClientBalances[sender] -= amount
			s.state.ClientBalances[receiver] += amount
			s.state.ExecutedRequests[pbEntry.ClientId] = pbEntry.Timestamp

			// Add to local committed log
			logEntry := CommittedLogEntry{
				SequenceNumber: pbEntry.SequenceNumber,
				Sender:         pbEntry.Sender,
				Receiver:       pbEntry.Receiver,
				Amount:         pbEntry.Amount,
				Timestamp:      pbEntry.Timestamp,
				ClientId:       pbEntry.ClientId,
			}
			s.state.CommittedLog = append(s.state.CommittedLog, logEntry)

			if pbEntry.SequenceNumber > s.state.LastExecutedSeq {
				s.state.LastExecutedSeq = pbEntry.SequenceNumber
			}
			executedCount++
		}
	}

	fmt.Printf("[Node %d] Catch-up complete: executed %d missing transactions, now at seq %d\n",
		s.state.NodeID, executedCount, s.state.LastExecutedSeq)

	return nil
}

// countActiveNodesInCluster counts how many nodes in this cluster are currently active
func (s *PaxosServer) countActiveNodesInCluster() int {
	// Must be called with s.state.mu locked
	if !s.state.IsActive {
		return 0
	}

	activeCount := 0
	for nodeID := range s.state.Nodes {
		if nodeID == s.state.NodeID {
			// Self is active (we're running this check)
			activeCount++
		} else {
			// Check if node is in active state (approximate - may not be 100% accurate)
			// For leader, we can optimistically count nodes that recently responded
			// For now, count all nodes except self (conservative estimate)
			// A more sophisticated approach would track node liveness
			activeCount++
		}
	}
	return activeCount
}

// broadcastAccept broadcasts ACCEPT message to all nodes and returns count of ACCEPTED responses
func (s *PaxosServer) broadcastAccept(ballot *pb.BallotNumber, sequenceNumber int32, clientRequest *pb.ClientRequest) int {
	return s.broadcastAcceptWithPhase(ballot, sequenceNumber, clientRequest, "")
}

func (s *PaxosServer) broadcastAcceptWithPhase(ballot *pb.BallotNumber, sequenceNumber int32, clientRequest *pb.ClientRequest, phase string) int {
	logPrintf("[Node %d] Broadcasting ACCEPT to all nodes for seq %d (phase: %s)\n", s.state.NodeID, sequenceNumber, phase)

	acceptMessage := &pb.AcceptMessage{
		Ballot:         ballot,
		SequenceNumber: sequenceNumber,
		ClientRequest:  clientRequest,
		NodeId:         int32(s.state.NodeID),
		Phase:          phase,
	}

	acceptedCount := 0
	resultChan := make(chan bool, len(s.state.Nodes))

	// Send to all nodes (including self)
	for nodeID, address := range s.state.Nodes {
		go func(nid int, addr string) {
			if nid == s.state.NodeID {
				// Send to self
				ctx := context.Background()
				_, err := s.SendAccept(ctx, acceptMessage)
				if err == nil {
					logPrintf("[Node %d] Self-accepted for seq %d\n", s.state.NodeID, sequenceNumber)
					resultChan <- true
				} else {
					logPrintf("[Node %d] Self-accept failed: %v\n", s.state.NodeID, err)
					resultChan <- false
				}
				return
			}

			// Connect to other nodes with timeout
			conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				// Silently fail - node might be inactive
				resultChan <- false
				return
			}
			defer conn.Close()

			client := pb.NewPaxosNodeClient(conn)
			// Add RPC timeout to prevent blocking on inactive nodes
			ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
			defer cancel()

			_, err = client.SendAccept(ctx, acceptMessage)

			if err != nil {
				// Silently fail - node might be inactive or timeout
				resultChan <- false
			} else {
				logPrintf("[Node %d] Node %d accepted for seq %d\n", s.state.NodeID, nid, sequenceNumber)
				resultChan <- true
			}
		}(nodeID, address)
	}

	// Wait for responses from all nodes with early termination
	majority := len(s.state.Nodes)/2 + 1
	for i := 0; i < len(s.state.Nodes); i++ {
		if <-resultChan {
			acceptedCount++
			// Early success: if we already have majority, we can return immediately
			if acceptedCount >= majority {
				// Drain remaining responses to avoid goroutine leaks
				go func(remaining int) {
					for j := 0; j < remaining; j++ {
						<-resultChan
					}
				}(len(s.state.Nodes) - i - 1)
				return acceptedCount
			}
		}
	}

	return acceptedCount
}

// broadcastCommit broadcasts COMMIT message to all nodes
func (s *PaxosServer) broadcastCommit(ballot *pb.BallotNumber, sequenceNumber int32, clientRequest *pb.ClientRequest) {
	s.broadcastCommitWithPhase(ballot, sequenceNumber, clientRequest, "")
}

func (s *PaxosServer) broadcastCommitWithPhase(ballot *pb.BallotNumber, sequenceNumber int32, clientRequest *pb.ClientRequest, phase string) {
	logPrintf("[Node %d] Broadcasting COMMIT to all nodes for seq %d\n", s.state.NodeID, sequenceNumber)

	commitMessage := &pb.CommitMessage{
		Ballot:         ballot,
		SequenceNumber: sequenceNumber,
		ClientRequest:  clientRequest,
		NodeId:         int32(s.state.NodeID),
		Phase:          phase, // Propagate 2PC phase information
	}

	// Send to all nodes (including self)
	for nodeID, address := range s.state.Nodes {
		go func(nid int, addr string) {
			if nid == s.state.NodeID {
				// Send to self
				ctx := context.Background()
				_, err := s.SendCommit(ctx, commitMessage)
				if err == nil {
					logPrintf("[Node %d] Self-committed for seq %d\n", s.state.NodeID, sequenceNumber)
				} else {
					logPrintf("[Node %d] Self-commit failed: %v\n", s.state.NodeID, err)
				}
				return
			}

			// Connect to other nodes with timeout
			conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				// Silently fail - node might be inactive
				return
			}
			defer conn.Close()

			client := pb.NewPaxosNodeClient(conn)
			// Add RPC timeout to prevent blocking on inactive nodes
			ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
			defer cancel()

			_, err = client.SendCommit(ctx, commitMessage)

			if err != nil {
				// Silently fail - node might be inactive or timeout
			} else {
				logPrintf("[Node %d] Node %d committed for seq %d\n", s.state.NodeID, nid, sequenceNumber)
			}
		}(nodeID, address)
	}
}

// executeTransaction processes a banking transaction
func (s *PaxosServer) executeTransaction(req *pb.ClientRequest) string {
	// If a custom transaction executor is set, use it (for EnhancedPaxosServerState)
	if s.TransactionExecutor != nil {
		return s.TransactionExecutor(req)
	}

	// Default implementation (in-memory only)
	fmt.Printf("[Node %d] Executing: %s -> %s, amount: %d\n",
		s.state.NodeID, req.Transaction.Sender, req.Transaction.Receiver, req.Transaction.Amount)

	sender := req.Transaction.Sender
	receiver := req.Transaction.Receiver
	amount := int(req.Transaction.Amount)

	if s.state.ClientBalances[sender] < amount {
		fmt.Printf("[Node %d] Transaction failed: insufficient balance\n", s.state.NodeID)
		return "failed"
	}

	s.state.ClientBalances[sender] -= amount
	s.state.ClientBalances[receiver] += amount
	s.state.ExecutedRequests[req.ClientId] = req.Timestamp

	fmt.Printf("[Node %d] Transaction executed successfully\n", s.state.NodeID)
	return "success"
}

// compareBallots compares two ballot numbers
func (s *PaxosServer) compareBallots(a, b *pb.BallotNumber) int {
	if a.Number > b.Number {
		return 1
	}
	if a.Number < b.Number {
		return -1
	}
	if a.NodeId > b.NodeId {
		return 1
	}
	if a.NodeId < b.NodeId {
		return -1
	}
	return 0
}

// PrintLog prints the log of processed messages for this node
// This displays each request's metadata showing progress through the stages
func (s *PaxosServer) PrintLog() {
	s.state.mu.RLock()
	defer s.state.mu.RUnlock()

	fmt.Printf("\n=== Node %d Log ===\n", s.state.NodeID)
	fmt.Printf("Node Status: Leader=%t, Active=%t\n", s.state.IsLeader, s.state.IsActive)
	fmt.Printf("Current Ballot: (%d,%d)\n", s.state.CurrentBallot.Number, s.state.CurrentBallot.NodeId)
	fmt.Printf("Last Executed Seq: %d\n", s.state.LastExecutedSeq)
	fmt.Printf("\nTotal Requests in Log: %d\n", len(s.state.AcceptLog))

	if len(s.state.AcceptLog) == 0 {
		fmt.Println("No requests in log yet")
	} else {
		fmt.Println("\nRequest Metadata (showing protocol stage progress):")
		fmt.Println("Seq | Ballot      | Client | Transaction   | Status")
		fmt.Println(strings.Repeat("-", 65))

		for _, entry := range s.state.AcceptLog {
			// Determine status
			status := "A" // Accepted

			// Check if committed
			isCommitted := false
			for _, committed := range s.state.CommittedLog {
				if committed.SequenceNumber == entry.AcceptSeq {
					isCommitted = true
					break
				}
			}

			if isCommitted {
				status = "C" // Committed

				// Check if executed
				if entry.AcceptSeq <= s.state.LastExecutedSeq {
					status = "E" // Executed
				}
			}

			// Format transaction info
			var txInfo string
			if entry.AcceptVal.RequestType == "NO-OP" || entry.AcceptVal.ClientId == "NO-OP" {
				txInfo = "NO-OP"
			} else {
				txInfo = fmt.Sprintf("%s→%s,%d",
					entry.AcceptVal.Transaction.Sender,
					entry.AcceptVal.Transaction.Receiver,
					entry.AcceptVal.Transaction.Amount)
			}

			fmt.Printf("%-3d | (%d,%-2d)     | %-6s | %-13s | %s\n",
				entry.AcceptSeq,
				entry.AcceptNum.Number, entry.AcceptNum.NodeId,
				entry.AcceptVal.ClientId,
				txInfo,
				status)
		}
	}
	fmt.Println("==================")
}

// PrintDB prints the current database state (client balances)
func (s *PaxosServer) PrintDB() {
	s.state.mu.RLock()
	defer s.state.mu.RUnlock()

	fmt.Printf("\n=== Node %d Database ===\n", s.state.NodeID)

	clients := make([]string, 0, len(s.state.ClientBalances))
	for client := range s.state.ClientBalances {
		clients = append(clients, client)
	}
	sort.Strings(clients)

	for _, client := range clients {
		fmt.Printf("Client %s: %d units\n", client, s.state.ClientBalances[client])
	}
	fmt.Println("========================")
}

// PrintStatus prints the status of a transaction by sequence number
// Status labels: A=Accepted, C=Committed, E=Executed, X=No Status
func (s *PaxosServer) PrintStatus(sequenceNumber int) {
	s.state.mu.RLock()
	defer s.state.mu.RUnlock()

	fmt.Printf("\n=== Node %d Status for Seq %d ===\n", s.state.NodeID, sequenceNumber)

	// Check if accepted (in AcceptLog)
	accepted := false
	var acceptEntry *pb.AcceptLogEntry
	for _, entry := range s.state.AcceptLog {
		if entry.AcceptSeq == int32(sequenceNumber) {
			accepted = true
			acceptEntry = entry
			break
		}
	}

	// Check if committed (in CommittedLog)
	committed := false
	var committedEntry *CommittedLogEntry
	for _, entry := range s.state.CommittedLog {
		if entry.SequenceNumber == int32(sequenceNumber) {
			committed = true
			committedEntry = &entry
			break
		}
	}

	// Check if executed (seq <= LastExecutedSeq)
	executed := int32(sequenceNumber) <= s.state.LastExecutedSeq

	// Determine status
	status := "X" // No Status
	if executed {
		status = "E" // Executed
	} else if committed {
		status = "C" // Committed
	} else if accepted {
		status = "A" // Accepted
	}

	fmt.Printf("Status: %s", status)

	// Show what the status means
	switch status {
	case "A":
		fmt.Printf(" (Accepted - valid accept message received from leader)\n")
	case "C":
		fmt.Printf(" (Committed - commit message received, awaiting execution)\n")
	case "E":
		fmt.Printf(" (Executed - transaction completed)\n")
	case "X":
		fmt.Printf(" (No Status - sequence not yet processed)\n")
	}

	// Show transaction details if available
	if acceptEntry != nil {
		fmt.Printf("Transaction Details:\n")
		if acceptEntry.AcceptVal.RequestType == "NO-OP" || acceptEntry.AcceptVal.ClientId == "NO-OP" {
			fmt.Printf("  Type: NO-OP\n")
		} else {
			fmt.Printf("  Client: %s\n", acceptEntry.AcceptVal.ClientId)
			fmt.Printf("  Transaction: %s → %s, %d units\n",
				acceptEntry.AcceptVal.Transaction.Sender,
				acceptEntry.AcceptVal.Transaction.Receiver,
				acceptEntry.AcceptVal.Transaction.Amount)
			fmt.Printf("  Timestamp: %d\n", acceptEntry.AcceptVal.Timestamp)
		}
		fmt.Printf("  Ballot: (%d,%d)\n", acceptEntry.AcceptNum.Number, acceptEntry.AcceptNum.NodeId)
	} else if committedEntry != nil {
		fmt.Printf("Transaction Details:\n")
		fmt.Printf("  Client: %s\n", committedEntry.ClientId)
		fmt.Printf("  Transaction: %s → %s, %d units\n",
			committedEntry.Sender, committedEntry.Receiver, committedEntry.Amount)
		fmt.Printf("  Timestamp: %d\n", committedEntry.Timestamp)
	}

	fmt.Println("===============================")
}

// PrintView prints all NEW-VIEW messages for this node
func (s *PaxosServer) PrintView() {
	s.state.mu.RLock()
	defer s.state.mu.RUnlock()

	fmt.Printf("\n=== Node %d NEW-VIEW History ===\n", s.state.NodeID)
	fmt.Printf("Total NEW-VIEW messages: %d\n", len(s.state.NewViewHistory))

	if len(s.state.NewViewHistory) == 0 {
		fmt.Println("No NEW-VIEW messages exchanged yet")
	} else {
		for i, nvEntry := range s.state.NewViewHistory {
			fmt.Printf("\n--- NEW-VIEW #%d ---\n", i+1)
			fmt.Printf("  Leader Node: %d\n", nvEntry.LeaderID)
			fmt.Printf("  Ballot: (%d,%d)\n", nvEntry.Ballot.Number, nvEntry.Ballot.NodeId)
			fmt.Printf("  Timestamp: %s\n", nvEntry.ReceivedAt.Format("15:04:05.000"))
			fmt.Printf("  AcceptLog entries: %d\n", len(nvEntry.AcceptLog))

			if len(nvEntry.AcceptLog) > 0 {
				fmt.Println("  Transactions:")
				for _, entry := range nvEntry.AcceptLog {
					if entry.AcceptVal.RequestType == "NO-OP" || entry.AcceptVal.ClientId == "NO-OP" {
						fmt.Printf("    Seq %d: NO-OP (ballot: %d,%d)\n",
							entry.AcceptSeq, entry.AcceptNum.Number, entry.AcceptNum.NodeId)
					} else {
						fmt.Printf("    Seq %d: %s → %s, %d units (ballot: %d,%d, client: %s, ts: %d)\n",
							entry.AcceptSeq,
							entry.AcceptVal.Transaction.Sender,
							entry.AcceptVal.Transaction.Receiver,
							entry.AcceptVal.Transaction.Amount,
							entry.AcceptNum.Number, entry.AcceptNum.NodeId,
							entry.AcceptVal.ClientId,
							entry.AcceptVal.Timestamp)
					}
				}
			}
		}
	}
	fmt.Println("=====================================")
}

// SetActive sets the node's active status
func (s *PaxosServer) SetActive(active bool) {
	s.state.mu.Lock()
	defer s.state.mu.Unlock()

	fmt.Printf("[Node %d] Setting active status to: %t\n", s.state.NodeID, active)
	s.state.IsActive = active
}

// SetLeader sets the node's leader status
func (s *PaxosServer) SetLeader(isLeader bool) {
	s.state.mu.Lock()
	defer s.state.mu.Unlock()

	fmt.Printf("[Node %d] Setting leader status to: %t\n", s.state.NodeID, isLeader)
	s.state.IsLeader = isLeader

	if isLeader {
		s.state.CurrentBallot.Number++
		fmt.Printf("[Node %d] New leader with ballot (%d,%d)\n",
			s.state.NodeID, s.state.CurrentBallot.Number, s.state.CurrentBallot.NodeId)
	}
}

// StartServer starts the gRPC server for this node
func (s *PaxosServer) StartServer(address string) error {
	fmt.Printf("[Node %d] Starting gRPC server on %s\n", s.state.NodeID, address)

	lis, err := net.Listen("tcp", address)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %v", address, err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterPaxosNodeServer(grpcServer, s)

	fmt.Printf("[Node %d] Server ready on %s\n", s.state.NodeID, address)

	go func() {
		if err := grpcServer.Serve(lis); err != nil {
			log.Printf("[Node %d] Server error: %v\n", s.state.NodeID, err)
		}
	}()

	return nil
}
