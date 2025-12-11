// server_integration.go - Server integration with 2PC, database, and resharding
package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"sync"
	"time"

	pb "paxos-banking/proto"

	"google.golang.org/grpc"

	_ "modernc.org/sqlite"
)

// MultiLogger handles logging to both console and file with different formats
type MultiLogger struct {
	nodeID     int
	fileLogger *log.Logger
	file       *os.File
}

// NewMultiLogger creates a new multi-logger instance
func NewMultiLogger(nodeID int, logFilePath string) (*MultiLogger, error) {
	// Create logs directory if it doesn't exist
	os.MkdirAll("logs", 0755)

	// Open log file for this node (append mode to preserve logs)
	logFile, err := os.OpenFile(logFilePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return nil, err
	}

	// Create file logger with timestamp prefix
	fileLogger := log.New(logFile, fmt.Sprintf("[Node%d] ", nodeID), log.LstdFlags)

	return &MultiLogger{
		nodeID:     nodeID,
		fileLogger: fileLogger,
		file:       logFile,
	}, nil
}

// Printf logs to both console (no timestamp) and file (with timestamp)
func (ml *MultiLogger) Printf(format string, v ...interface{}) {
	// Console output without timestamp
	fmt.Printf(format, v...)

	// File output with timestamp
	ml.fileLogger.Printf(format, v...)
}

// Close closes the log file
func (ml *MultiLogger) Close() error {
	if ml.file != nil {
		return ml.file.Close()
	}
	return nil
}

// Global logger instance per node
var nodeLogger *MultiLogger

// logPrintf is a helper that uses nodeLogger if available, otherwise falls back to fmt.Printf
func logPrintf(format string, v ...interface{}) {
	if nodeLogger != nil {
		nodeLogger.Printf(format, v...)
	} else {
		fmt.Printf(format, v...)
	}
}

// TeeWriter writes to multiple writers
type TeeWriter struct {
	writers []io.Writer
	mu      sync.Mutex
}

func (t *TeeWriter) Write(p []byte) (n int, err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, w := range t.writers {
		n, err = w.Write(p)
		if err != nil {
			return
		}
	}
	return len(p), nil
}

// Enhanced PaxosServer with 2PC and database support
type EnhancedPaxosServerState struct {
	*PaxosServer
	db                 *Database
	tpc                *TwoPhaseCommitCoordinator
	lockMgr            *LockManager
	wal                *WriteAheadLog
	twoPCSeq           map[string]int32 // txID -> seqNum used in PREPARE (participant side)
	clusterID          int
	transactionHistory *TransactionHistory
	partitioner        *HypergraphPartitioner
	reshardingExecutor *ReshardingExecutor
	performanceMetrics *PerformanceMetrics
	shardMapping       map[string]int // item -> cluster mapping
	mu                 sync.RWMutex
}

// PerformanceMetrics tracks system performance indicators
type PerformanceMetrics struct {
	totalRequests      int64
	successfulRequests int64
	failedRequests     int64
	totalLatency       time.Duration
	startTime          time.Time
	requestTimes       []time.Duration
	mu                 sync.RWMutex
}

// NewPerformanceMetrics initializes performance tracking
func NewPerformanceMetrics() *PerformanceMetrics {
	return &PerformanceMetrics{
		startTime:    time.Now(),
		requestTimes: make([]time.Duration, 0),
	}
}

// RecordRequest logs a completed request with latency
func (pm *PerformanceMetrics) RecordRequest(duration time.Duration, success bool) {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	pm.totalRequests++
	pm.requestTimes = append(pm.requestTimes, duration)
	pm.totalLatency += duration

	if success {
		pm.successfulRequests++
	} else {
		pm.failedRequests++
	}
}

// GetMetrics returns current performance metrics
func (pm *PerformanceMetrics) GetMetrics() map[string]interface{} {
	pm.mu.RLock()
	defer pm.mu.RUnlock()

	uptime := time.Since(pm.startTime)
	throughput := float64(pm.successfulRequests) / uptime.Seconds()

	var avgLatency, minLatency, maxLatency time.Duration
	if len(pm.requestTimes) > 0 {
		avgLatency = pm.totalLatency / time.Duration(len(pm.requestTimes))
		minLatency = pm.requestTimes[0]
		maxLatency = pm.requestTimes[0]

		for _, d := range pm.requestTimes {
			if d < minLatency {
				minLatency = d
			}
			if d > maxLatency {
				maxLatency = d
			}
		}
	}

	return map[string]interface{}{
		"total_requests":   pm.totalRequests,
		"successful":       pm.successfulRequests,
		"failed":           pm.failedRequests,
		"throughput_rps":   fmt.Sprintf("%.2f", throughput),
		"avg_latency_ms":   fmt.Sprintf("%.2f", avgLatency.Seconds()*1000),
		"min_latency_ms":   fmt.Sprintf("%.2f", minLatency.Seconds()*1000),
		"max_latency_ms":   fmt.Sprintf("%.2f", maxLatency.Seconds()*1000),
		"total_latency_ms": fmt.Sprintf("%.2f", pm.totalLatency.Seconds()*1000),
		"uptime_seconds":   fmt.Sprintf("%.2f", uptime.Seconds()),
	}
}

// InitializeServer sets up the enhanced Paxos server with all components
func InitializeEnhancedServer(nodeID int, clusterID int, nodes map[int]string) (*EnhancedPaxosServerState, error) {
	logPrintf("[Server Init] Initializing node %d in cluster %d\n", nodeID, clusterID)

	// Extract cluster nodes for Paxos consensus (only nodes in same cluster)
	clusterNodes := make(map[int]string)
	startNode := (clusterID-1)*3 + 1
	endNode := clusterID * 3
	for i := startNode; i <= endNode; i++ {
		if addr, exists := nodes[i]; exists {
			clusterNodes[i] = addr
		}
	}

	// Initialize Paxos server with cluster nodes only
	paxosServer := NewPaxosServer(nodeID, clusterNodes, true)

	// Set correct default leader for each cluster
	if clusterID == 1 {
		paxosServer.state.CurrentLeaderID = 1
	} else if clusterID == 2 {
		paxosServer.state.CurrentLeaderID = 4
	} else if clusterID == 3 {
		paxosServer.state.CurrentLeaderID = 7
	}

	// Initialize database
	db, err := NewDatabase(nodeID)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize database: %v", err)
	}

	// Initialize shard mapping
	shardMapping := make(map[string]int)
	for i := 1; i <= 3000; i++ {
		shardMapping[fmt.Sprintf("%d", i)] = 1
	}
	for i := 3001; i <= 6000; i++ {
		shardMapping[fmt.Sprintf("%d", i)] = 2
	}
	for i := 6001; i <= 9000; i++ {
		shardMapping[fmt.Sprintf("%d", i)] = 3
	}

	// Initialize 2PC components (uses all nodes for cross-cluster communication)
	tpc := NewTwoPhaseCommitCoordinator(nodeID, clusterID, db.conn, nodes, shardMapping)
	lockMgr := NewLockManager()
	wal := NewWriteAheadLog()

	// Set Paxos server reference in 2PC coordinator (will be set after server creation)

	// Initialize resharding components
	transHistory := NewTransactionHistory(10000)
	partitioner := NewHypergraphPartitioner(3)
	executor := NewReshardingExecutor(nodeID, clusterID, db)

	// Initialize metrics
	metrics := NewPerformanceMetrics()

	enhancedServer := &EnhancedPaxosServerState{
		PaxosServer:        paxosServer,
		db:                 db,
		tpc:                tpc,
		lockMgr:            lockMgr,
		wal:                wal,
		twoPCSeq:           make(map[string]int32),
		clusterID:          clusterID,
		transactionHistory: transHistory,
		partitioner:        partitioner,
		reshardingExecutor: executor,
		performanceMetrics: metrics,
		shardMapping:       shardMapping,
	}

	// Set the transaction executor callback to use database-backed execution
	paxosServer.TransactionExecutor = enhancedServer.executeTransaction

	// Set Paxos server reference in 2PC coordinator
	tpc.SetPaxosServer(paxosServer)

	fmt.Printf("[Server Init] Node %d fully initialized\n", nodeID)
	return enhancedServer, nil
}

// executeTransaction overrides PaxosServer.executeTransaction to persist to database
func (es *EnhancedPaxosServerState) executeTransaction(req *pb.ClientRequest) string {
	// Skip execution for 2PC COMMIT/ABORT phases (execution already happened in PREPARE phase)
	if req.RequestType == "2PC-COMMIT" || req.RequestType == "2PC-ABORT" {
		logPrintf("[Node %d] Skipping execution for 2PC %s phase (execution already done in PREPARE)\n",
			es.state.NodeID, req.RequestType)
		return "success"
	}

	// Check if this is a 2PC PREPARE phase transaction
	is2PCPREPARE := req.RequestType == "2PC-PREPARE"

	logPrintf("[Node %d] Executing with DB persistence: %s -> %s, amount: %d (2PC-PREPARE: %v)\n",
		es.state.NodeID, req.Transaction.Sender, req.Transaction.Receiver, req.Transaction.Amount, is2PCPREPARE)

	sender := req.Transaction.Sender
	receiver := req.Transaction.Receiver
	amount := int(req.Transaction.Amount)

	if is2PCPREPARE {
		// During 2PC PREPARE phase, each cluster only updates accounts in its shard
		// Coordinator cluster updates SENDER, Participant cluster updates RECEIVER

		// Try sender first (coordinator cluster)
		senderBalance, errSender := es.db.GetBalance(sender)
		if errSender == nil {
			// Sender is in my cluster - update sender only
			if senderBalance < amount {
				fmt.Printf("[Node %d] Transaction failed: insufficient balance (has %d, needs %d)\n",
					es.state.NodeID, senderBalance, amount)
				return "failed"
			}

			// Update sender balance
			es.state.ClientBalances[sender] = senderBalance - amount
			es.state.ExecutedRequests[req.ClientId] = req.Timestamp

			err := es.db.UpdateBalance(sender, senderBalance-amount)
			if err != nil {
				fmt.Printf("[Node %d] Failed to update sender balance in DB: %v\n", es.state.NodeID, err)
				es.state.ClientBalances[sender] = senderBalance
				return "failed"
			}

			logPrintf("[Node %d] 2PC PREPARE: Updated sender %s balance (%d -> %d)\n",
				es.state.NodeID, sender, senderBalance, senderBalance-amount)
			return "success"
		}

		// Try receiver (participant cluster)
		receiverBalance, errReceiver := es.db.GetBalance(receiver)
		if errReceiver == nil {
			// Receiver is in my cluster - update receiver only
			es.state.ClientBalances[receiver] = receiverBalance + amount
			es.state.ExecutedRequests[req.ClientId] = req.Timestamp

			err := es.db.UpdateBalance(receiver, receiverBalance+amount)
			if err != nil {
				fmt.Printf("[Node %d] Failed to update receiver balance in DB: %v\n", es.state.NodeID, err)
				es.state.ClientBalances[receiver] = receiverBalance
				return "failed"
			}

			logPrintf("[Node %d] 2PC PREPARE: Updated receiver %s balance (%d -> %d)\n",
				es.state.NodeID, receiver, receiverBalance, receiverBalance+amount)
			return "success"
		}

		// Neither sender nor receiver in my cluster - this shouldn't happen in 2PC
		fmt.Printf("[Node %d] ERROR: 2PC PREPARE but neither sender nor receiver in my cluster\n", es.state.NodeID)
		return "failed"
	}

	// Regular intra-shard transaction - update both sender and receiver
	// Get current balances from database
	senderBalance, err := es.db.GetBalance(sender)
	if err != nil {
		fmt.Printf("[Node %d] Failed to get sender balance: %v\n", es.state.NodeID, err)
		return "failed"
	}

	receiverBalance, err := es.db.GetBalance(receiver)
	if err != nil {
		fmt.Printf("[Node %d] Failed to get receiver balance: %v\n", es.state.NodeID, err)
		return "failed"
	}

	// Check sufficient balance
	if senderBalance < amount {
		fmt.Printf("[Node %d] Transaction failed: insufficient balance (has %d, needs %d)\n",
			es.state.NodeID, senderBalance, amount)
		return "failed"
	}

	// Update in-memory state
	es.state.ClientBalances[sender] = senderBalance - amount
	es.state.ClientBalances[receiver] = receiverBalance + amount
	es.state.ExecutedRequests[req.ClientId] = req.Timestamp

	// Persist to database
	err = es.db.UpdateBalance(sender, senderBalance-amount)
	if err != nil {
		fmt.Printf("[Node %d] Failed to update sender balance in DB: %v\n", es.state.NodeID, err)
		// Rollback in-memory changes
		es.state.ClientBalances[sender] = senderBalance
		es.state.ClientBalances[receiver] = receiverBalance
		return "failed"
	}

	err = es.db.UpdateBalance(receiver, receiverBalance+amount)
	if err != nil {
		fmt.Printf("[Node %d] Failed to update receiver balance in DB: %v\n", es.state.NodeID, err)
		// Rollback sender update
		es.db.UpdateBalance(sender, senderBalance)
		es.state.ClientBalances[sender] = senderBalance
		es.state.ClientBalances[receiver] = receiverBalance
		return "failed"
	}

	// Log transaction
	txID := fmt.Sprintf("%s-%d", req.ClientId, req.Timestamp)
	es.db.LogTransaction(txID, sender, receiver, amount, "committed", time.Now().Unix())

	logPrintf("[Node %d] Transaction executed and persisted successfully\n", es.state.NodeID)
	return "success"
}

// GetBalance overrides PaxosServer.GetBalance to return database balances instead of in-memory
func (es *EnhancedPaxosServerState) GetBalance(ctx context.Context, req *pb.BalanceRequest) (*pb.BalanceResponse, error) {
	es.mu.RLock()
	defer es.mu.RUnlock()

	logPrintf("[Node %d] Received balance request (querying database)\n", es.state.NodeID)

	// Query database for all balances
	dbBalances, err := es.db.GetAllBalances()
	if err != nil {
		fmt.Printf("[Node %d] Error querying database balances: %v\n", es.state.NodeID, err)
		return nil, fmt.Errorf("failed to query balances: %v", err)
	}

	// Convert to protobuf format
	balances := make(map[string]int32)
	for accountID, balance := range dbBalances {
		balances[accountID] = int32(balance)
	}

	response := &pb.BalanceResponse{
		Balances: balances,
	}

	logPrintf("[Node %d] Sending balance response with %d accounts from database\n", es.state.NodeID, len(balances))
	return response, nil
}

// HandleClientRequest overrides base PaxosServer to add lock checking for intra-shard transactions
// Per spec: "The leader needs to ensure there are no locks on data items s and r. If data item s or r
// is already locked, the leader simply skips the transaction. Otherwise, it obtains locks on both items
// before sending an accept message."
func (es *EnhancedPaxosServerState) HandleClientRequest(ctx context.Context, req *pb.ClientRequest) (*pb.ReplyMessage, error) {
	// First check if this is a valid leader and active node (delegate to base server for these checks)
	es.state.mu.RLock()
	if !es.state.IsActive {
		es.state.mu.RUnlock()
		return nil, fmt.Errorf("node is inactive")
	}

	isLeader := es.state.IsLeader
	es.state.mu.RUnlock()

	// If not leader, delegate to base server to handle relay
	if !isLeader {
		return es.PaxosServer.HandleClientRequest(ctx, req)
	}

	// Leader path: First check if accounts belong to this cluster
	sender := req.Transaction.Sender
	receiver := req.Transaction.Receiver

	senderCluster := es.getClusterForItem(sender)
	receiverCluster := es.getClusterForItem(receiver)

	// Check if this is the correct cluster for this transaction
	if senderCluster != es.clusterID {
		fmt.Printf("[Node %d] REJECT: Transaction sender %s belongs to cluster %d, not cluster %d\n",
			es.state.NodeID, sender, senderCluster, es.clusterID)
		return nil, fmt.Errorf("wrong cluster: sender belongs to cluster %d", senderCluster)
	}

	// For intra-shard transactions, both must be in same cluster
	if receiverCluster != es.clusterID {
		// This is a cross-shard transaction - route to 2PC protocol
		fmt.Printf("[Node %d] Note: Receiver %s belongs to cluster %d (cross-shard transaction)\n",
			es.state.NodeID, receiver, receiverCluster)

		// Process via 2PC instead of regular Paxos
		result := es.ProcessCrossShardTransaction(ctx, req)

		return &pb.ReplyMessage{
			Result:   result,
			LeaderId: int32(es.state.NodeID),
		}, nil
	}

	// Intra-shard transaction - check locks and proceed with regular Paxos
	// Check if sender or receiver is locked
	if es.lockMgr.IsLocked(sender) {
		fmt.Printf("[Node %d] SKIP transaction: sender %s is locked\n", es.state.NodeID, sender)
		// Per spec: "simply skips the transaction" - don't send reply, client will retry
		return nil, fmt.Errorf("sender locked, skipping transaction")
	}

	if es.lockMgr.IsLocked(receiver) {
		fmt.Printf("[Node %d] SKIP transaction: receiver %s is locked\n", es.state.NodeID, receiver)
		// Per spec: "simply skips the transaction" - don't send reply, client will retry
		return nil, fmt.Errorf("receiver locked, skipping transaction")
	}

	// Acquire locks on BOTH accounts before running Paxos
	// This ensures no concurrent transactions can access these accounts during processing
	fmt.Printf("[Node %d] Acquiring locks on sender=%s and receiver=%s\n", es.state.NodeID, sender, receiver)

	if !es.lockMgr.AcquireLock(sender) {
		fmt.Printf("[Node %d] Failed to acquire lock on sender %s\n", es.state.NodeID, sender)
		return nil, fmt.Errorf("failed to acquire sender lock")
	}

	if !es.lockMgr.AcquireLock(receiver) {
		// Failed to acquire receiver lock, release sender lock
		es.lockMgr.ReleaseLock(sender)
		fmt.Printf("[Node %d] Failed to acquire lock on receiver %s, released sender lock\n", es.state.NodeID, receiver)
		return nil, fmt.Errorf("failed to acquire receiver lock")
	}

	fmt.Printf("[Node %d] Successfully acquired locks on both accounts\n", es.state.NodeID)

	// Now run Paxos consensus via base server
	reply, err := es.PaxosServer.HandleClientRequest(ctx, req)

	// ALWAYS release locks after transaction completes (success or failure)
	// This ensures locks don't get stuck if consensus fails
	es.lockMgr.ReleaseLock(sender)
	es.lockMgr.ReleaseLock(receiver)
	fmt.Printf("[Node %d] Released locks on sender=%s and receiver=%s (err=%v)\n", es.state.NodeID, sender, receiver, err)

	return reply, err
}

// PrintBalance retrieves and displays balance for a specific account across all nodes
func (es *EnhancedPaxosServerState) PrintBalance(accountID string) (map[int]int, error) {
	balances := make(map[int]int)

	balance, err := es.db.GetBalance(accountID)
	if err != nil {
		return nil, fmt.Errorf("account not found: %s", accountID)
	}

	balances[es.state.NodeID] = balance
	return balances, nil
}

// PrintDB prints all modified account balances in this node
func (es *EnhancedPaxosServerState) PrintDB() {
	es.mu.RLock()
	defer es.mu.RUnlock()

	fmt.Printf("\n=== Node %d Database State ===\n", es.state.NodeID)

	balances, err := es.db.GetAllBalances()
	if err != nil {
		fmt.Printf("Failed to retrieve balances: %v\n", err)
		return
	}

	modifiedCount := 0
	for accountID, balance := range balances {
		// Only show modified accounts (initial balance is 10)
		if balance != 10 {
			fmt.Printf("%s: %d\n", accountID, balance)
			modifiedCount++
		}
	}

	if modifiedCount == 0 {
		fmt.Println("No modified accounts")
	} else {
		fmt.Printf("Total modified accounts: %d\n", modifiedCount)
	}
}

// PrintView displays all NEW-VIEW messages received
func (es *EnhancedPaxosServerState) PrintView() {
	es.state.mu.RLock()
	defer es.state.mu.RUnlock()

	fmt.Printf("\n=== Node %d View History ===\n", es.state.NodeID)
	fmt.Printf("Total view changes: %d\n", len(es.state.NewViewHistory))

	for i, entry := range es.state.NewViewHistory {
		fmt.Printf("View %d: Leader=%d, Ballot=(%d,%d), Timestamp=%s\n",
			i+1,
			entry.LeaderID,
			entry.Ballot.Number,
			entry.Ballot.NodeId,
			entry.ReceivedAt.Format("15:04:05.000"))
	}
}

// PrintReshard displays all data resharding events
func (es *EnhancedPaxosServerState) PrintReshard() {
	fmt.Printf("\n=== Resharding Events ===\n")

	events, err := es.db.GetReshardingEvents()
	if err != nil {
		fmt.Printf("Failed to retrieve resharding events: %v\n", err)
		return
	}

	if len(events) == 0 {
		fmt.Println("No resharding events recorded")
		return
	}

	for _, event := range events {
		itemID := event["item_id"].(string)
		srcCluster := event["source_cluster"].(int)
		dstCluster := event["destination_cluster"].(int)
		fmt.Printf("(%s, c%d, c%d)\n", itemID, srcCluster, dstCluster)
	}
}

// PrintPerformance displays throughput and latency statistics
func (es *EnhancedPaxosServerState) PrintPerformance() {
	fmt.Printf("\n=== Performance Metrics ===\n")

	metrics := es.performanceMetrics.GetMetrics()
	for key, value := range metrics {
		fmt.Printf("%s: %v\n", key, value)
	}
}

// ProcessCrossShard handles cross-shard transactions using 2PC
func (es *EnhancedPaxosServerState) ProcessCrossShardTransaction(ctx context.Context, req *pb.ClientRequest) string {
	sender := req.Transaction.Sender
	receiver := req.Transaction.Receiver
	amount := int(req.Transaction.Amount)

	senderCluster := es.getClusterForItem(sender)
	receiverCluster := es.getClusterForItem(receiver)

	// Check if actually cross-shard
	if senderCluster == receiverCluster {
		// Process as intra-shard instead
		return es.executeTransaction(req)
	}

	fmt.Printf("[Node %d] Processing 2PC: %s (C%d) -> %s (C%d)\n",
		es.state.NodeID, sender, senderCluster, receiver, receiverCluster)

	// Only coordinator cluster processes
	if senderCluster != es.clusterID {
		return "failed: not coordinator"
	}

	// Initiate 2PC (includes Paxos-P and sender balance update)
	txID, err := es.tpc.InitiateTwoPhaseCommit(sender, receiver, amount, req)
	if err != nil {
		if err.Error() == "SKIP: sender locked" || err.Error() == "SKIP: failed to acquire sender lock" {
			fmt.Printf("[Node %d] SKIP: Coordinator cannot lock sender, client will retry\n", es.state.NodeID)
			return "skipped" // Don't send reply - client will retry
		}
		fmt.Printf("[Node %d] 2PC initiation failed: %v\n", es.state.NodeID, err)
		return "failed"
	}

	// Send prepare phase to participant
	err = es.tpc.SendPreparePhase(txID, receiver, amount)
	if err != nil {
		if err.Error() == "ABORT: receiver locked" || err.Error() == "ABORT: failed to acquire receiver lock" {
			fmt.Printf("[Node %d] ABORT: Participant cannot lock receiver\n", es.state.NodeID)
		} else {
			fmt.Printf("[Node %d] Prepare phase failed: %v\n", es.state.NodeID, err)
		}
		es.tpc.AbortPhase(txID, sender, receiver, amount, req)
		return "aborted"
	}

	// Commit phase (includes Paxos-C and lock release)
	err = es.tpc.CommitPhase(txID, sender, receiver, amount, req)
	if err != nil {
		fmt.Printf("[Node %d] Commit phase failed: %v\n", es.state.NodeID, err)
		es.tpc.AbortPhase(txID, sender, receiver, amount, req)
		return "aborted"
	}

	es.db.LogTransaction(txID, sender, receiver, amount, "committed", time.Now().Unix())
	return "success"
}

// ExecuteReadOnly handles balance query transactions
func (es *EnhancedPaxosServerState) ExecuteReadOnly(accountID string) (int, error) {
	// Check if account is locked (per Q&A: need to check lock for read-only)
	if es.lockMgr.IsLocked(accountID) {
		fmt.Printf("[Node %d] Account %s is locked, skipping read-only transaction\n", es.state.NodeID, accountID)
		// Skip - return error so client will retry
		return 0, fmt.Errorf("account locked, skipped")
	}

	balance, err := es.db.GetBalance(accountID)
	if err != nil {
		return 0, fmt.Errorf("account not found: %s", accountID)
	}
	return balance, nil
}

// TriggerResharding initiates dynamic resharding based on transaction patterns
func (es *EnhancedPaxosServerState) TriggerResharding() {
	fmt.Printf("[Node %d] Triggering resharding...\n", es.state.NodeID)

	// Compute optimal partition
	newMapping := es.partitioner.ComputeOptimalPartition()

	// Execute resharding
	movedItems := es.reshardingExecutor.ExecuteResharding(es.shardMapping, newMapping)

	fmt.Printf("[Node %d] Resharding complete: %d items moved\n", es.state.NodeID, len(movedItems))

	// Update shard mapping
	es.mu.Lock()
	es.shardMapping = newMapping
	es.mu.Unlock()
}

// getClusterForItem determines cluster ownership for a data item
func (es *EnhancedPaxosServerState) getClusterForItem(itemID string) int {
	es.mu.RLock()
	cluster, exists := es.shardMapping[itemID]
	es.mu.RUnlock()

	if exists {
		return cluster
	}

	// Fallback to range-based mapping for new items
	var id int
	_, err := fmt.Sscanf(itemID, "%d", &id)
	if err != nil {
		// For simple client IDs, use hash
		if len(itemID) == 1 {
			val := int(itemID[0])
			return val%3 + 1
		}
		return 1
	}

	// Range-based for numeric IDs
	if id <= 3000 {
		return 1
	} else if id <= 6000 {
		return 2
	} else {
		return 3
	}
}

// RecordTransaction adds transaction to history for resharding analysis
func (es *EnhancedPaxosServerState) RecordTransaction(items []string, txType string) {
	es.transactionHistory.AddTransaction(items, txType, es.clusterID)
}

// StartServer starts the gRPC server (override to register EnhancedPaxosServerState)
func (es *EnhancedPaxosServerState) StartServer(address string) error {
	// Initialize multi-logger for this node
	var err error
	nodeLogger, err = NewMultiLogger(es.state.NodeID, fmt.Sprintf("logs/node_%d.log", es.state.NodeID))
	if err != nil {
		fmt.Printf("[Node %d] Warning: Could not create logger: %v\n", es.state.NodeID, err)
	} else {
		// Use nodeLogger for all subsequent logging
		nodeLogger.Printf("[Node %d] Starting gRPC server on %s\n", es.state.NodeID, address)
	}

	lis, err := net.Listen("tcp", address)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %v", address, err)
	}

	grpcServer := grpc.NewServer()
	// Register EnhancedPaxosServerState (not base PaxosServer) to use override methods
	pb.RegisterPaxosNodeServer(grpcServer, es)

	if nodeLogger != nil {
		nodeLogger.Printf("[Node %d] Server ready on %s\n", es.state.NodeID, address)
	} else {
		fmt.Printf("[Node %d] Server ready on %s\n", es.state.NodeID, address)
	}

	go func() {
		if err := grpcServer.Serve(lis); err != nil {
			if nodeLogger != nil {
				nodeLogger.Printf("[Node %d] Server error: %v\n", es.state.NodeID, err)
			} else {
				log.Printf("[Node %d] Server error: %v\n", es.state.NodeID, err)
			}
		}
	}()

	return nil
}

// FlushState implements the FlushState RPC to reset system state between test sets
func (es *EnhancedPaxosServerState) FlushState(ctx context.Context, req *pb.FlushStateRequest) (*pb.Response, error) {
	es.mu.Lock()
	defer es.mu.Unlock()

	fmt.Printf("[Node %d] FLUSHING SYSTEM STATE\n", es.state.NodeID)

	// 1. Clear database and reinitialize
	err := es.db.ClearDatabase()
	if err != nil {
		fmt.Printf("[Node %d] Error clearing database: %v\n", es.state.NodeID, err)
		return &pb.Response{Success: false, Message: fmt.Sprintf("Failed to clear database: %v", err)}, nil
	}

	// Reinitialize schema and accounts
	err = es.db.initializeSchema()
	if err != nil {
		fmt.Printf("[Node %d] Error reinitializing schema: %v\n", es.state.NodeID, err)
		return &pb.Response{Success: false, Message: fmt.Sprintf("Failed to reinitialize schema: %v", err)}, nil
	}

	err = es.db.initializeTestAccounts()
	if err != nil {
		fmt.Printf("[Node %d] Error reinitializing accounts: %v\n", es.state.NodeID, err)
		return &pb.Response{Success: false, Message: fmt.Sprintf("Failed to reinitialize accounts: %v", err)}, nil
	}

	// 2. Reset in-memory state
	es.state.SequenceNumber = 1
	es.state.LastExecutedSeq = 0
	es.state.AcceptLog = make([]*pb.AcceptLogEntry, 0)
	es.state.CommittedLog = make([]CommittedLogEntry, 0)
	es.state.ExecutedRequests = make(map[string]int64)
	es.state.ClientBalances = make(map[string]int)
	es.state.PendingRequests = make([]*pb.ClientRequest, 0)
	es.state.NewViewHistory = make([]NewViewHistoryEntry, 0)

	// 3. Reset ballot numbers and leadership structure
	es.state.CurrentBallot = &pb.BallotNumber{Number: 0, NodeId: int32(es.state.NodeID)}
	es.state.PromisedBallot = &pb.BallotNumber{Number: 0, NodeId: 0}
	es.state.AcceptedBallot = &pb.BallotNumber{Number: 0, NodeId: 0}
	es.state.AcceptedValue = nil

	// Reset IsLeader to default cluster leaders (n1, n4, n7) at start of each test set
	// Per spec: "n1, n4, and n7 should be elected as the leaders of the different clusters"
	if es.state.NodeID == 1 || es.state.NodeID == 4 || es.state.NodeID == 7 {
		es.state.IsLeader = true
	} else {
		es.state.IsLeader = false
	}

	// Reset CurrentLeaderID to default cluster leaders
	if es.state.NodeID >= 1 && es.state.NodeID <= 3 {
		es.state.CurrentLeaderID = 1
	} else if es.state.NodeID >= 4 && es.state.NodeID <= 6 {
		es.state.CurrentLeaderID = 4
	} else {
		es.state.CurrentLeaderID = 7
	}

	// Keep IsActive unchanged - it persists across test sets

	// 3.5. Reset timer state
	// Stop any existing timer by sending stop signal
	if es.state.TimerRunning {
		select {
		case es.state.timerStopChan <- true:
			fmt.Printf("[Node %d] Stopped existing timer during flush\n", es.state.NodeID)
		default:
			// Timer channel full or no timer running, continue
		}
		es.state.TimerRunning = false
	}
	// Reset election state
	es.state.ElectionInProgress = false
	es.state.ReceivedPrepares = make(map[int]*pb.PrepareMessage)

	// 4. Reset locks and WAL
	es.lockMgr = NewLockManager()
	es.wal = NewWriteAheadLog()
	es.twoPCSeq = make(map[string]int32)

	// 5. Reset transaction history for resharding (but NOT shard mapping - it persists)
	es.transactionHistory = NewTransactionHistory(10000)

	// 6. Reset performance metrics (per Q&A: should be per test case)
	es.performanceMetrics = NewPerformanceMetrics()

	// NOTE: shardMapping is NOT reset - it persists across test cases after resharding

	fmt.Printf("[Node %d] System state flushed successfully\n", es.state.NodeID)

	return &pb.Response{Success: true, Message: "State flushed successfully"}, nil
}

// Close gracefully shuts down all components
func (es *EnhancedPaxosServerState) Close() error {
	fmt.Printf("[Node %d] Shutting down...\n", es.state.NodeID)
	return es.db.Close()
}

// HandleTwoPhaseCommitPrepare handles PREPARE request from coordinator (participant side)
func (es *EnhancedPaxosServerState) HandleTwoPhaseCommitPrepare(ctx context.Context, req *pb.TwoPhaseCommitPrepare) (*pb.TwoPhaseCommitResponse, error) {
	receiverID := req.Receiver
	amount := int(req.Amount)
	txID := req.TransactionId

	fmt.Printf("[Node %d] [2PC Participant] Received PREPARE for txID=%s, receiver=%s, amount=%d\n",
		es.state.NodeID, txID, receiverID, amount)

	// Check if receiver is locked
	if es.lockMgr.IsLocked(receiverID) {
		fmt.Printf("[Node %d] [2PC Participant] ABORT: receiver %s is locked\n", es.state.NodeID, receiverID)
		// Run Paxos with 'A' marker to log ABORT
		es.runPaxosAbort(txID, receiverID, amount, req)
		return &pb.TwoPhaseCommitResponse{
			TransactionId: txID,
			Status:        "ABORTED",
			Message:       "receiver locked",
		}, nil
	}

	// Acquire lock on receiver
	if !es.lockMgr.AcquireLock(receiverID) {
		fmt.Printf("[Node %d] [2PC Participant] ABORT: failed to acquire lock on receiver %s\n", es.state.NodeID, receiverID)
		es.runPaxosAbort(txID, receiverID, amount, req)
		return &pb.TwoPhaseCommitResponse{
			TransactionId: txID,
			Status:        "ABORTED",
			Message:       "failed to acquire receiver lock",
		}, nil
	}

	// Verify receiver exists in database
	_, err := es.db.GetBalance(receiverID)
	if err != nil {
		es.lockMgr.ReleaseLock(receiverID)
		return &pb.TwoPhaseCommitResponse{
			TransactionId: txID,
			Status:        "ABORTED",
			Message:       "receiver not found",
		}, nil
	}

	// Get sequence number for this transaction
	es.state.mu.Lock()
	seqNum := es.state.SequenceNumber
	es.state.SequenceNumber++
	ballot := es.state.CurrentBallot
	es.state.mu.Unlock()
	es.twoPCSeq[txID] = int32(seqNum)

	// Create ClientRequest for Paxos
	clientReq := &pb.ClientRequest{
		Transaction: &pb.Transaction{
			Sender:   req.Sender,
			Receiver: receiverID,
			Amount:   req.Amount,
		},
		Timestamp:   req.Timestamp,
		ClientId:    txID,
		RequestType: "2PC-PREPARE",
	}

	// Run Paxos with 'P' marker for PREPARE phase
	fmt.Printf("[Node %d] [2PC Participant] Running Paxos-P for seq %d (txID: %s)\n", es.state.NodeID, seqNum, txID)
	acceptedCount := es.PaxosServer.broadcastAcceptWithPhase(ballot, int32(seqNum), clientReq, "P")
	majority := len(es.state.Nodes)/2 + 1
	if acceptedCount < majority {
		es.lockMgr.ReleaseLock(receiverID)
		es.state.mu.Lock()
		es.state.SequenceNumber-- // Rollback sequence number
		es.state.mu.Unlock()
		return &pb.TwoPhaseCommitResponse{
			TransactionId: txID,
			Status:        "ABORTED",
			Message:       "failed to reach consensus",
		}, nil
	}

	// Broadcast COMMIT message for PREPARE phase (execution will happen when COMMIT is received)
	es.PaxosServer.broadcastCommitWithPhase(ballot, int32(seqNum), clientReq, "P")

	fmt.Printf("[Node %d] [2PC Participant] PREPARE phase consensus reached for txID=%s, seq=%d\n",
		es.state.NodeID, txID, seqNum)

	return &pb.TwoPhaseCommitResponse{
		TransactionId: txID,
		Status:        "PREPARED",
		Message:       "prepare successful",
	}, nil
}

// HandleTwoPhaseCommitCommit handles COMMIT request from coordinator (participant side)
func (es *EnhancedPaxosServerState) HandleTwoPhaseCommitCommit(ctx context.Context, req *pb.TwoPhaseCommitCommit) (*pb.TwoPhaseCommitAck, error) {
	txID := req.TransactionId
	receiverID := req.Receiver

	fmt.Printf("[Node %d] [2PC Participant] Received COMMIT for txID=%s, receiver=%s\n",
		es.state.NodeID, txID, receiverID)

	seqNum, ok := es.twoPCSeq[txID]
	if !ok {
		return &pb.TwoPhaseCommitAck{
			TransactionId: txID,
			Status:        "FAILED",
		}, fmt.Errorf("missing prepare sequence for tx %s", txID)
	}
	es.state.mu.RLock()
	ballot := es.state.CurrentBallot
	es.state.mu.RUnlock()

	// Create ClientRequest for Paxos
	clientReq := &pb.ClientRequest{
		Transaction: &pb.Transaction{
			Sender:   req.Sender,
			Receiver: receiverID,
			Amount:   req.Amount,
		},
		Timestamp:   time.Now().Unix(),
		ClientId:    txID,
		RequestType: "2PC-COMMIT",
	}

	// Run Paxos with 'C' marker for COMMIT phase (same sequence number)
	fmt.Printf("[Node %d] [2PC Participant] Running Paxos-C for seq %d (txID: %s)\n", es.state.NodeID, seqNum, txID)
	acceptedCount := es.PaxosServer.broadcastAcceptWithPhase(ballot, int32(seqNum), clientReq, "C")
	majority := len(es.state.Nodes)/2 + 1
	if acceptedCount < majority {
		return &pb.TwoPhaseCommitAck{
			TransactionId: txID,
			Status:        "FAILED",
		}, fmt.Errorf("failed to reach consensus in COMMIT phase")
	}

	// Broadcast COMMIT message for COMMIT phase to backup nodes
	es.PaxosServer.broadcastCommitWithPhase(ballot, int32(seqNum), clientReq, "C")

	// Release lock on receiver (COMMIT phase)
	es.lockMgr.ReleaseLock(receiverID)
	es.wal.DeleteEntries(txID) // Clear WAL after successful commit
	delete(es.twoPCSeq, txID)

	fmt.Printf("[Node %d] [2PC Participant] Transaction %s COMMITTED\n", es.state.NodeID, txID)

	return &pb.TwoPhaseCommitAck{
		TransactionId: txID,
		Status:        "COMMITTED",
	}, nil
}

// HandleTwoPhaseCommitAbort handles ABORT request from coordinator (participant side)
func (es *EnhancedPaxosServerState) HandleTwoPhaseCommitAbort(ctx context.Context, req *pb.TwoPhaseCommitAbort) (*pb.TwoPhaseCommitAck, error) {
	txID := req.TransactionId
	receiverID := req.Receiver

	fmt.Printf("[Node %d] [2PC Participant] Received ABORT for txID=%s, receiver=%s\n",
		es.state.NodeID, txID, receiverID)

	seqNum, ok := es.twoPCSeq[txID]
	if !ok {
		return &pb.TwoPhaseCommitAck{
			TransactionId: txID,
			Status:        "ABORTED",
		}, fmt.Errorf("missing prepare sequence for tx %s", txID)
	}
	es.state.mu.RLock()
	ballot := es.state.CurrentBallot
	es.state.mu.RUnlock()

	// Create ClientRequest for Paxos
	clientReq := &pb.ClientRequest{
		Transaction: &pb.Transaction{
			Sender:   req.Sender,
			Receiver: receiverID,
			Amount:   req.Amount,
		},
		Timestamp:   time.Now().Unix(),
		ClientId:    txID,
		RequestType: "2PC-ABORT",
	}

	// Run Paxos with 'A' marker for ABORT phase
	fmt.Printf("[Node %d] [2PC Participant] Running Paxos-A for seq %d (txID: %s)\n", es.state.NodeID, seqNum, txID)
	acceptedCount := es.PaxosServer.broadcastAcceptWithPhase(ballot, int32(seqNum), clientReq, "A")
	majority := len(es.state.Nodes)/2 + 1
	if acceptedCount < majority {
		fmt.Printf("[Node %d] [2PC Participant] Warning: Failed to reach consensus for ABORT\n", es.state.NodeID)
	} else {
		// Broadcast COMMIT message for ABORT phase to backup nodes
		es.PaxosServer.broadcastCommitWithPhase(ballot, int32(seqNum), clientReq, "A")
	}

	// Get WAL entries and undo changes
	entries := es.wal.GetEntries(txID)
	for _, entry := range entries {
		// Restore old value
		_, err := es.db.conn.Exec("UPDATE accounts SET balance = ? WHERE account_id = ?", entry.OldValue, entry.ItemID)
		if err != nil {
			fmt.Printf("[Node %d] [2PC Participant] Failed to undo WAL entry for %s: %v\n", es.state.NodeID, entry.ItemID, err)
		} else {
			fmt.Printf("[Node %d] [2PC Participant] Undid change: %s (%d -> %d)\n", es.state.NodeID, entry.ItemID, entry.NewValue, entry.OldValue)
		}

		// Release lock on item
		es.lockMgr.ReleaseLock(entry.ItemID)
	}

	// Clear WAL for this transaction
	es.wal.DeleteEntries(txID)
	delete(es.twoPCSeq, txID)

	fmt.Printf("[Node %d] [2PC Participant] Transaction %s ABORTED\n", es.state.NodeID, txID)

	return &pb.TwoPhaseCommitAck{
		TransactionId: txID,
		Status:        "ABORTED",
	}, nil
}

// runPaxosAbort runs Paxos with 'A' marker to log ABORT decision
func (es *EnhancedPaxosServerState) runPaxosAbort(txID, receiverID string, amount int, req *pb.TwoPhaseCommitPrepare) {
	es.state.mu.Lock()
	seqNum := es.state.SequenceNumber
	es.state.SequenceNumber++
	ballot := es.state.CurrentBallot
	es.state.mu.Unlock()
	es.twoPCSeq[txID] = int32(seqNum)

	clientReq := &pb.ClientRequest{
		Transaction: &pb.Transaction{
			Sender:   req.Sender,
			Receiver: receiverID,
			Amount:   req.Amount,
		},
		Timestamp:   req.Timestamp,
		ClientId:    txID,
		RequestType: "2PC-ABORT",
	}

	acceptedCount := es.PaxosServer.broadcastAcceptWithPhase(ballot, int32(seqNum), clientReq, "A")
	majority := len(es.state.Nodes)/2 + 1
	if acceptedCount >= majority {
		// Broadcast COMMIT message for ABORT phase to backup nodes
		es.PaxosServer.broadcastCommitWithPhase(ballot, int32(seqNum), clientReq, "A")
	}
}
