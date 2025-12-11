// server_2pc.go - Two-Phase Commit implementation for cross-shard transactions
package main

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"time"

	pb "paxos-banking/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	_ "modernc.org/sqlite"
)

// LockManager handles distributed locks on data items across shards
type LockManager struct {
	locks map[string]bool // Maps itemID to locked status
	mu    sync.RWMutex
}

// NewLockManager creates a new lock manager instance
func NewLockManager() *LockManager {
	return &LockManager{
		locks: make(map[string]bool),
	}
}

// AcquireLock attempts to acquire a lock on a data item atomically
func (lm *LockManager) AcquireLock(itemID string) bool {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	if lm.locks[itemID] {
		return false // Already locked
	}
	lm.locks[itemID] = true
	return true
}

// ReleaseLock releases a lock on a data item immediately
func (lm *LockManager) ReleaseLock(itemID string) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	delete(lm.locks, itemID)
}

// IsLocked checks if a data item is currently locked somewhere
func (lm *LockManager) IsLocked(itemID string) bool {
	lm.mu.RLock()
	defer lm.mu.RUnlock()
	return lm.locks[itemID]
}

// WALEntry represents a write-ahead log entry for undo/redo operations
type WALEntry struct {
	TransactionID string
	ItemID        string
	OldValue      int
	NewValue      int
	Timestamp     time.Time
	Phase         string // "PREPARE" or "COMMIT"
}

// WriteAheadLog tracks changes for undo operations during 2PC abort
type WriteAheadLog struct {
	entries map[string][]WALEntry // txID -> list of WAL entries
	mu      sync.RWMutex
}

// NewWriteAheadLog creates a new write-ahead log instance
func NewWriteAheadLog() *WriteAheadLog {
	return &WriteAheadLog{
		entries: make(map[string][]WALEntry),
	}
}

// AddEntry adds a WAL entry for tracking during the prepare phase
func (wal *WriteAheadLog) AddEntry(txID, itemID string, oldVal, newVal int, phase string) {
	wal.mu.Lock()
	defer wal.mu.Unlock()
	entry := WALEntry{
		TransactionID: txID,
		ItemID:        itemID,
		OldValue:      oldVal,
		NewValue:      newVal,
		Timestamp:     time.Now(),
		Phase:         phase,
	}
	wal.entries[txID] = append(wal.entries[txID], entry)
}

// GetEntries retrieves all WAL entries for a transaction
func (wal *WriteAheadLog) GetEntries(txID string) []WALEntry {
	wal.mu.RLock()
	defer wal.mu.RUnlock()
	if entries, exists := wal.entries[txID]; exists {
		return entries
	}
	return []WALEntry{}
}

// DeleteEntries removes WAL entries after successful commit
func (wal *WriteAheadLog) DeleteEntries(txID string) {
	wal.mu.Lock()
	defer wal.mu.Unlock()
	delete(wal.entries, txID)
}

// TwoPhaseCommitCoordinator orchestrates 2PC protocol across clusters
type TwoPhaseCommitCoordinator struct {
	nodeID        int
	clusterID     int
	db            *sql.DB
	lockMgr       *LockManager
	wal           *WriteAheadLog
	pendingTxns   map[string]*CrossShardTransaction
	mu            sync.RWMutex
	nodeAddresses map[int]string
	shardMapping  map[string]int // itemID -> clusterID
	paxosServer   *PaxosServer   // Reference to Paxos server for running consensus
}

// CrossShardTransaction represents a transaction spanning multiple shards
type CrossShardTransaction struct {
	TransactionID string
	SenderID      string
	ReceiverID    string
	Amount        int
	CoordinatorID int
	ParticipantID int
	SequenceNum   int32  // Sequence number used for Paxos consensus
	Phase         string // "PREPARE" or "COMMIT"
	PreparedTime  time.Time
	CommitTime    time.Time
	Status        string // "PREPARING", "PREPARED", "COMMITTED", "ABORTED"
}

// NewTwoPhaseCommitCoordinator creates a new 2PC coordinator instance
func NewTwoPhaseCommitCoordinator(nodeID, clusterID int, db *sql.DB, nodeAddresses map[int]string, shardMapping map[string]int) *TwoPhaseCommitCoordinator {
	return &TwoPhaseCommitCoordinator{
		nodeID:        nodeID,
		clusterID:     clusterID,
		db:            db,
		lockMgr:       NewLockManager(),
		wal:           NewWriteAheadLog(),
		pendingTxns:   make(map[string]*CrossShardTransaction),
		nodeAddresses: nodeAddresses,
		shardMapping:  shardMapping,
	}
}

// SetPaxosServer sets the reference to the Paxos server for running consensus
func (tpc *TwoPhaseCommitCoordinator) SetPaxosServer(server *PaxosServer) {
	tpc.paxosServer = server
}

// getParticipantClusterLeader finds the current leader of the participant cluster
func (tpc *TwoPhaseCommitCoordinator) getParticipantClusterLeader(participantClusterID int) (int, string, error) {
	// Determine cluster nodes
	var clusterNodes []int
	if participantClusterID == 1 {
		clusterNodes = []int{1, 2, 3}
	} else if participantClusterID == 2 {
		clusterNodes = []int{4, 5, 6}
	} else if participantClusterID == 3 {
		clusterNodes = []int{7, 8, 9}
	} else {
		return 0, "", fmt.Errorf("invalid cluster ID: %d", participantClusterID)
	}

	// Try to query nodes in participant cluster to find leader
	for _, nodeID := range clusterNodes {
		address, exists := tpc.nodeAddresses[nodeID]
		if !exists {
			continue
		}

		conn, err := grpc.Dial(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			continue
		}
		defer conn.Close()

		client := pb.NewPaxosNodeClient(conn)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		response, err := client.GetLeader(ctx, &pb.GetLeaderRequest{})
		cancel()

		if err == nil && response.IsActive {
			leaderID := int(response.LeaderId)
			leaderAddr := tpc.nodeAddresses[leaderID]
			fmt.Printf("[2PC] Found participant cluster %d leader: node %d\n", participantClusterID, leaderID)
			return leaderID, leaderAddr, nil
		}
	}

	// Default to initial leader if discovery fails
	var defaultLeader int
	if participantClusterID == 1 {
		defaultLeader = 1
	} else if participantClusterID == 2 {
		defaultLeader = 4
	} else {
		defaultLeader = 7
	}
	defaultAddr := tpc.nodeAddresses[defaultLeader]
	fmt.Printf("[2PC] Using default leader for cluster %d: node %d\n", participantClusterID, defaultLeader)
	return defaultLeader, defaultAddr, nil
}

// InitiateTwoPhaseCommit starts a cross-shard transaction as coordinator
// Per Q&A: "If the coordinator is not able to obtain a lock on the sender... coordinator should simply
// skip the transaction."
func (tpc *TwoPhaseCommitCoordinator) InitiateTwoPhaseCommit(senderID, receiverID string, amount int, req *pb.ClientRequest) (string, error) {
	txID := fmt.Sprintf("2PC-%d-%d", time.Now().Unix(), time.Now().Nanosecond())

	// Check if sender is locked FIRST (before running Paxos)
	if tpc.lockMgr.IsLocked(senderID) {
		fmt.Printf("[2PC Coordinator] SKIP: sender %s is already locked, will not run Paxos\n", senderID)
		return "", fmt.Errorf("SKIP: sender locked")
	}

	// Acquire lock on sender in coordinator cluster
	if !tpc.lockMgr.AcquireLock(senderID) {
		fmt.Printf("[2PC Coordinator] SKIP: failed to acquire lock on sender %s\n", senderID)
		return "", fmt.Errorf("SKIP: failed to acquire sender lock")
	}

	// Check sender balance
	var balance int
	err := tpc.db.QueryRow("SELECT balance FROM accounts WHERE account_id = ?", senderID).Scan(&balance)
	if err != nil || balance < amount {
		tpc.lockMgr.ReleaseLock(senderID)
		return "", fmt.Errorf("insufficient balance for sender %s", senderID)
	}

	// Get sequence number for this transaction
	tpc.paxosServer.state.mu.Lock()
	seqNum := tpc.paxosServer.state.SequenceNumber
	tpc.paxosServer.state.SequenceNumber++
	tpc.paxosServer.state.mu.Unlock()

	// Record prepare phase in transaction log
	cstx := &CrossShardTransaction{
		TransactionID: txID,
		SenderID:      senderID,
		ReceiverID:    receiverID,
		Amount:        amount,
		CoordinatorID: tpc.nodeID,
		ParticipantID: tpc.shardMapping[receiverID],
		SequenceNum:   int32(seqNum),
		Phase:         "PREPARE",
		PreparedTime:  time.Now(),
		Status:        "PREPARING",
	}
	tpc.mu.Lock()
	tpc.pendingTxns[txID] = cstx
	tpc.mu.Unlock()

	// Create ClientRequest with 2PC-PREPARE marker for Paxos
	clientReq := &pb.ClientRequest{
		Transaction: req.Transaction,
		Timestamp:   req.Timestamp,
		ClientId:    txID, // Use transaction ID as client ID for 2PC
		RequestType: "2PC-PREPARE",
	}

	// Run Paxos with 'P' marker for PREPARE phase
	fmt.Printf("[2PC Coordinator] Running Paxos-P for seq %d (txID: %s)\n", seqNum, txID)
	ballot := tpc.paxosServer.state.CurrentBallot

	// Broadcast ACCEPT with 'P' marker
	acceptedCount := tpc.paxosServer.broadcastAcceptWithPhase(ballot, int32(seqNum), clientReq, "P")
	majority := len(tpc.paxosServer.state.Nodes)/2 + 1
	if acceptedCount < majority {
		tpc.lockMgr.ReleaseLock(senderID)
		tpc.paxosServer.state.mu.Lock()
		tpc.paxosServer.state.SequenceNumber-- // Rollback sequence number
		tpc.paxosServer.state.mu.Unlock()
		return "", fmt.Errorf("failed to reach consensus in PREPARE phase")
	}

	// Broadcast COMMIT message for PREPARE phase (execution will happen when COMMIT is received)
	tpc.paxosServer.broadcastCommitWithPhase(ballot, int32(seqNum), clientReq, "P")

	fmt.Printf("[2PC Coordinator] PREPARE phase consensus reached for txID=%s, seq=%d\n", txID, seqNum)

	return txID, nil
}

// SendPreparePhase sends prepare request to participant cluster via gRPC
func (tpc *TwoPhaseCommitCoordinator) SendPreparePhase(txID, receiverID string, amount int) error {
	participantClusterID := tpc.shardMapping[receiverID]
	if participantClusterID == tpc.clusterID {
		return fmt.Errorf("receiver should be in different cluster for 2PC")
	}

	tpc.mu.RLock()
	cstx, exists := tpc.pendingTxns[txID]
	tpc.mu.RUnlock()
	if !exists {
		return fmt.Errorf("transaction %s not found", txID)
	}

	// Find participant cluster leader
	leaderID, leaderAddr, err := tpc.getParticipantClusterLeader(participantClusterID)
	if err != nil {
		return fmt.Errorf("failed to find participant leader: %v", err)
	}

	fmt.Printf("[2PC Coordinator] Sending PREPARE to participant cluster %d leader (node %d at %s)\n",
		participantClusterID, leaderID, leaderAddr)

	// Connect to participant leader
	conn, err := grpc.Dial(leaderAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("failed to connect to participant leader: %v", err)
	}
	defer conn.Close()

	client := pb.NewPaxosNodeClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Send PREPARE request
	prepareReq := &pb.TwoPhaseCommitPrepare{
		TransactionId:        txID,
		Sender:               cstx.SenderID,
		Receiver:             receiverID,
		Amount:               int32(amount),
		CoordinatorNodeId:    int32(tpc.nodeID),
		CoordinatorClusterId: int32(tpc.clusterID),
		Timestamp:            time.Now().Unix(),
	}

	response, err := client.HandleTwoPhaseCommitPrepare(ctx, prepareReq)
	if err != nil {
		return fmt.Errorf("PREPARE request failed: %v", err)
	}

	if response.Status == "ABORTED" {
		fmt.Printf("[2PC Coordinator] Participant aborted transaction: %s\n", response.Message)
		return fmt.Errorf("ABORT: %s", response.Message)
	}

	if response.Status != "PREPARED" {
		return fmt.Errorf("unexpected response status: %s", response.Status)
	}

	fmt.Printf("[2PC Coordinator] Received PREPARED from participant\n")
	cstx.Status = "PREPARED"
	return nil
}

// CommitPhase runs COMMIT phase consensus and sends COMMIT to participant
func (tpc *TwoPhaseCommitCoordinator) CommitPhase(txID, senderID, receiverID string, amount int, req *pb.ClientRequest) error {
	tpc.mu.Lock()
	cstx, exists := tpc.pendingTxns[txID]
	if !exists {
		tpc.mu.Unlock()
		return fmt.Errorf("transaction %s not found", txID)
	}
	seqNum := cstx.SequenceNum
	cstx.Phase = "COMMIT"
	cstx.CommitTime = time.Now()
	cstx.Status = "COMMITTING"
	tpc.mu.Unlock()

	// Create ClientRequest with 2PC-COMMIT marker for Paxos
	commitClientReq := &pb.ClientRequest{
		Transaction: req.Transaction,
		Timestamp:   req.Timestamp,
		ClientId:    txID,
		RequestType: "2PC-COMMIT",
	}

	// Run Paxos with 'C' marker for COMMIT phase (same sequence number)
	fmt.Printf("[2PC Coordinator] Running Paxos-C for seq %d (txID: %s)\n", seqNum, txID)
	ballot := tpc.paxosServer.state.CurrentBallot

	// Broadcast ACCEPT with 'C' marker
	acceptedCount := tpc.paxosServer.broadcastAcceptWithPhase(ballot, seqNum, commitClientReq, "C")
	majority := len(tpc.paxosServer.state.Nodes)/2 + 1
	if acceptedCount < majority {
		return fmt.Errorf("failed to reach consensus in COMMIT phase")
	}

	// Broadcast COMMIT message for COMMIT phase to backup nodes
	tpc.paxosServer.broadcastCommitWithPhase(ballot, seqNum, commitClientReq, "C")

	// Release lock on sender (COMMIT phase)
	tpc.lockMgr.ReleaseLock(senderID)
	tpc.wal.DeleteEntries(txID) // Clear WAL after successful commit

	// Send COMMIT message to participant
	participantClusterID := tpc.shardMapping[receiverID]
	leaderID, leaderAddr, err := tpc.getParticipantClusterLeader(participantClusterID)
	if err != nil {
		return fmt.Errorf("failed to find participant leader: %v", err)
	}
	fmt.Printf("[2PC Coordinator] Sending COMMIT to participant cluster %d leader (node %d at %s)\n",
		participantClusterID, leaderID, leaderAddr)

	conn, err := grpc.Dial(leaderAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("failed to connect to participant leader: %v", err)
	}
	defer conn.Close()

	client := pb.NewPaxosNodeClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	commitReq := &pb.TwoPhaseCommitCommit{
		TransactionId: txID,
		Sender:        senderID,
		Receiver:      receiverID,
		Amount:        int32(amount),
	}

	ack, err := client.HandleTwoPhaseCommitCommit(ctx, commitReq)
	if err != nil {
		return fmt.Errorf("COMMIT request failed: %v", err)
	}

	if ack.Status != "COMMITTED" {
		return fmt.Errorf("participant did not commit: %s", ack.Status)
	}

	tpc.mu.Lock()
	cstx.Status = "COMMITTED"
	tpc.mu.Unlock()

	fmt.Printf("[2PC Coordinator] Transaction %s COMMITTED successfully\n", txID)
	return nil
}

// AbortPhase runs ABORT phase consensus and sends ABORT to participant
func (tpc *TwoPhaseCommitCoordinator) AbortPhase(txID, senderID, receiverID string, amount int, req *pb.ClientRequest) error {
	tpc.mu.Lock()
	cstx, exists := tpc.pendingTxns[txID]
	if !exists {
		tpc.mu.Unlock()
		return fmt.Errorf("transaction %s not found", txID)
	}
	seqNum := cstx.SequenceNum
	cstx.Status = "ABORTING"
	tpc.mu.Unlock()

	fmt.Printf("[2PC Coordinator] Aborting transaction %s, rolling back using WAL\n", txID)

	// Create ClientRequest with 2PC-ABORT marker for Paxos
	abortClientReq := &pb.ClientRequest{
		Transaction: req.Transaction,
		Timestamp:   req.Timestamp,
		ClientId:    txID,
		RequestType: "2PC-ABORT",
	}

	// Run Paxos with 'A' marker for ABORT phase (same sequence number)
	fmt.Printf("[2PC Coordinator] Running Paxos-A for seq %d (txID: %s)\n", seqNum, txID)
	ballot := tpc.paxosServer.state.CurrentBallot

	// Broadcast ACCEPT with 'A' marker
	acceptedCount := tpc.paxosServer.broadcastAcceptWithPhase(ballot, seqNum, abortClientReq, "A")
	majority := len(tpc.paxosServer.state.Nodes)/2 + 1
	if acceptedCount < majority {
		fmt.Printf("[2PC Coordinator] Warning: Failed to reach consensus for ABORT, proceeding anyway\n")
	}

	// Get WAL entries and undo changes
	entries := tpc.wal.GetEntries(txID)
	for _, entry := range entries {
		// Restore old value
		_, err := tpc.db.Exec("UPDATE accounts SET balance = ? WHERE account_id = ?", entry.OldValue, entry.ItemID)
		if err != nil {
			fmt.Printf("[2PC Coordinator] Failed to undo WAL entry for %s: %v\n", entry.ItemID, err)
		} else {
			fmt.Printf("[2PC Coordinator] Undid change: %s (%d -> %d)\n", entry.ItemID, entry.NewValue, entry.OldValue)
		}

		// Release lock on item
		tpc.lockMgr.ReleaseLock(entry.ItemID)
	}

	// Clear WAL for this transaction
	tpc.wal.DeleteEntries(txID)

	// Send ABORT message to participant (if participant hasn't already aborted)
	participantClusterID := tpc.shardMapping[receiverID]
	leaderID, leaderAddr, err := tpc.getParticipantClusterLeader(participantClusterID)
	if err == nil {
		fmt.Printf("[2PC Coordinator] Sending ABORT to participant cluster %d leader (node %d at %s)\n",
			participantClusterID, leaderID, leaderAddr)
		conn, err := grpc.Dial(leaderAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err == nil {
			defer conn.Close()
			client := pb.NewPaxosNodeClient(conn)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			abortReq := &pb.TwoPhaseCommitAbort{
				TransactionId: txID,
				Sender:        senderID,
				Receiver:      receiverID,
				Amount:        int32(amount),
			}

			client.HandleTwoPhaseCommitAbort(ctx, abortReq) // Ignore error - participant may have already aborted
			cancel()
		}
	}

	tpc.mu.Lock()
	cstx.Status = "ABORTED"
	tpc.mu.Unlock()

	fmt.Printf("[2PC Coordinator] Transaction %s ABORTED\n", txID)
	return nil
}
