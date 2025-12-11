// client.go - Banking client implementation - Final Commit
package main

import (
	"bufio"
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"log"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	pb "paxos-banking/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// BenchmarkStats tracks performance metrics for requests
type BenchmarkStats struct {
	requestTimes []time.Duration // Individual request times
	mu           sync.Mutex
}

// NewBenchmarkStats creates a new benchmark stats tracker
func NewBenchmarkStats() *BenchmarkStats {
	return &BenchmarkStats{
		requestTimes: make([]time.Duration, 0),
	}
}

// RecordRequest silently records the time taken for a request
func (bs *BenchmarkStats) RecordRequest(duration time.Duration) {
	bs.mu.Lock()
	defer bs.mu.Unlock()
	bs.requestTimes = append(bs.requestTimes, duration)
}

// GetAverageTime calculates and returns the average request time
func (bs *BenchmarkStats) GetAverageTime() time.Duration {
	bs.mu.Lock()
	defer bs.mu.Unlock()

	if len(bs.requestTimes) == 0 {
		return 0
	}

	var total time.Duration
	for _, t := range bs.requestTimes {
		total += t
	}

	return total / time.Duration(len(bs.requestTimes))
}

// GetStats returns detailed statistics
func (bs *BenchmarkStats) GetStats() (count int, avgTime time.Duration, minTime time.Duration, maxTime time.Duration) {
	bs.mu.Lock()
	defer bs.mu.Unlock()

	count = len(bs.requestTimes)
	if count == 0 {
		return 0, 0, 0, 0
	}

	var total time.Duration
	minTime = bs.requestTimes[0]
	maxTime = bs.requestTimes[0]

	for _, t := range bs.requestTimes {
		total += t
		if t < minTime {
			minTime = t
		}
		if t > maxTime {
			maxTime = t
		}
	}

	avgTime = total / time.Duration(count)
	return count, avgTime, minTime, maxTime
}

// Global shard mapping that persists across test sets
var (
	shardMapping = map[int]int{
		// Initialize with default range-based mapping
		// Cluster 1: 1-3000, Cluster 2: 3001-6000, Cluster 3: 6001-9000
	}
	shardMappingMu sync.RWMutex
	
	// Transaction history for resharding analysis (only last test set)
	transactionHistory []ReshardTransaction
	transactionHistoryMu sync.Mutex
)

// ReshardTransaction tracks a transaction for resharding analysis
type ReshardTransaction struct {
	Sender   int
	Receiver int
	IsReadWrite bool
}

// Client represents a banking client
type Client struct {
	ID            string
	LastTimestamp int64
	CurrentLeader int
	NodeAddresses map[int]string
	Connections   map[int]pb.PaxosNodeClient
	mu            sync.Mutex
	benchStats    *BenchmarkStats // Benchmark statistics tracker
}

// FailedTransaction represents a transaction that failed to reach consensus
type FailedTransaction struct {
	Sender      string
	Receiver    string
	Amount      int
	Timestamp   int64
	ClientID    string
	FirstFailed time.Time // Track when first failed for backoff calculation
	RetryCount  int       // Track number of retries
	IsAborted   bool      // If true, this transaction was explicitly aborted (don't retry)
}

// RetryQueue manages failed transactions for background retry
// Per Q&A: Retries should NOT continue across test set boundaries
type RetryQueue struct {
	queue         chan *FailedTransaction
	clients       map[string]*Client
	nodeAddresses map[int]string
	mu            sync.RWMutex
	stopChan      chan bool
	wg            sync.WaitGroup
	maxRetries    int  // Maximum retries per transaction
	testSetActive bool // Flag to stop retries when test set ends
}

// NewRetryQueue creates a new retry queue manager
// Per Q&A: Retries are only for SKIPPED transactions (no lock, no quorum), NOT ABORTED
func NewRetryQueue(nodeAddresses map[int]string, bufferSize int, maxRetries int) *RetryQueue {
	rq := &RetryQueue{
		queue:         make(chan *FailedTransaction, bufferSize),
		clients:       make(map[string]*Client),
		nodeAddresses: nodeAddresses,
		stopChan:      make(chan bool),
		maxRetries:    maxRetries,
		testSetActive: true,
	}

	// Start retry workers (silent background operation)
	numWorkers := 3 // 3 concurrent retry workers
	for i := 0; i < numWorkers; i++ {
		rq.wg.Add(1)
		go rq.retryWorker(i)
	}

	return rq
}

// retryWorker processes failed transactions from the queue continuously
func (rq *RetryQueue) retryWorker(workerID int) {
	defer rq.wg.Done()

	for {
		select {
		case <-rq.stopChan:
			return

		case failedTx := <-rq.queue:
			if failedTx == nil {
				continue
			}

			// Get or create client for this sender
			rq.mu.Lock()
			client, exists := rq.clients[failedTx.ClientID]
			if !exists {
				client = NewClient(failedTx.ClientID, rq.nodeAddresses)
				rq.clients[failedTx.ClientID] = client
			}
			rq.mu.Unlock()

			// Calculate backoff based on how long this transaction has been failing
			elapsed := time.Since(failedTx.FirstFailed)
			backoff := 50 * time.Millisecond // Retry Backoff: 50ms base (optimized)
			if elapsed > 3*time.Second {
				backoff = 200 * time.Millisecond // Retry Backoff: 200ms for persistent failures
			} else if elapsed > 1*time.Second {
				backoff = 100 * time.Millisecond // Retry Backoff: 100ms intermediate
			}
			time.Sleep(backoff)

			// Check if test set is still active (don't retry across test set boundaries)
			rq.mu.RLock()
			testSetActive := rq.testSetActive
			maxRetries := rq.maxRetries
			rq.mu.RUnlock()

			if !testSetActive {
				// Test set ended, stop retrying
				continue
			}

			// Check if this transaction was aborted (don't retry aborted transactions)
			if failedTx.IsAborted {
				continue
			}

			// Check retry limit
			failedTx.RetryCount++
			if failedTx.RetryCount > maxRetries {
				// Exceeded max retries, give up
				continue
			}

			// Attempt the transaction silently
			err := client.SendTransaction(failedTx.Sender, failedTx.Receiver, failedTx.Amount)

			if err != nil {
				// Check if it's an abort (don't retry)
				if strings.Contains(err.Error(), "aborted") || strings.Contains(err.Error(), "ABORT") {
					failedTx.IsAborted = true
					continue
				}

				// Still failed - re-queue if test set still active
				rq.mu.RLock()
				stillActive := rq.testSetActive
				rq.mu.RUnlock()

				if stillActive {
					select {
					case rq.queue <- failedTx:
						// Successfully re-queued
					default:
						// Queue full, drop this attempt
					}
				}
			}
			// If successful, transaction is logged by SendTransaction, so do nothing here
		}
	}
}

// AddFailedTransaction adds a failed transaction to the retry queue
// Per Q&A: Only retry SKIPPED transactions (no quorum, locked), NOT ABORTED transactions
func (rq *RetryQueue) AddFailedTransaction(sender, receiver string, amount int, clientID string, isAborted bool) {
	// Don't queue aborted transactions (they won't be retried per Q&A)
	if isAborted {
		return
	}

	// Check if test set is still active
	rq.mu.RLock()
	if !rq.testSetActive {
		rq.mu.RUnlock()
		return
	}
	rq.mu.RUnlock()

	failedTx := &FailedTransaction{
		Sender:      sender,
		Receiver:    receiver,
		Amount:      amount,
		Timestamp:   time.Now().UnixMilli(),
		ClientID:    clientID,
		FirstFailed: time.Now(),
		RetryCount:  0,
		IsAborted:   false,
	}

	select {
	case rq.queue <- failedTx:
		// Silently queued
	default:
		// Queue full - wait a bit and try again
		time.Sleep(10 * time.Millisecond) // Coordination Delay: 10ms (optimized)
		select {
		case rq.queue <- failedTx:
		default:
			// Still full, drop silently
		}
	}
}

// Stop stops the retry queue and all workers
func (rq *RetryQueue) Stop() {
	close(rq.stopChan)
	rq.wg.Wait()
}

// EndTestSet marks the end of a test set, stopping all retries
// Per project spec: Retries should NOT continue across test set boundaries
func (rq *RetryQueue) EndTestSet() {
	rq.mu.Lock()
	rq.testSetActive = false
	rq.mu.Unlock()

	// Drain the queue (discard pending retries)
	for len(rq.queue) > 0 {
		<-rq.queue
	}
}

// StartTestSet marks the start of a new test set, enabling retries
func (rq *RetryQueue) StartTestSet() {
	rq.mu.Lock()
	rq.testSetActive = true
	rq.mu.Unlock()
}

// GetQueueStatus returns the current queue status
func (rq *RetryQueue) GetQueueStatus() (int, int) {
	return len(rq.queue), cap(rq.queue)
}

// NewClient creates a new banking client
func NewClient(clientID string, nodeAddresses map[int]string) *Client {
	fmt.Printf("[Client %s] Creating new client\n", clientID)

	return &Client{
		ID:            clientID,
		LastTimestamp: 0,
		CurrentLeader: 1, // Default to node 1 as leader
		NodeAddresses: nodeAddresses,
		Connections:   make(map[int]pb.PaxosNodeClient),
		benchStats:    NewBenchmarkStats(),
	}
}

// ConnectToNode establishes connection to a specific node
func (c *Client) ConnectToNode(nodeID int) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if _, exists := c.Connections[nodeID]; exists {
		return nil // Already connected
	}

	address := c.NodeAddresses[nodeID]
	fmt.Printf("[Client %s] Connecting to node %d at %s\n", c.ID, nodeID, address)

	conn, err := grpc.Dial(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("failed to connect to node %d: %v", nodeID, err)
	}

	c.Connections[nodeID] = pb.NewPaxosNodeClient(conn)
	fmt.Printf("[Client %s] Connected to node %d\n", c.ID, nodeID)
	return nil
}

// DiscoverLeader queries nodes to find the current leader
// It's cluster-aware and only queries nodes within the correct cluster based on the client's ID
func (c *Client) DiscoverLeader() (int, error) {
	fmt.Printf("[Client %s] Discovering current leader...\n", c.ID)

	// Determine which cluster this client belongs to based on client ID
	expectedLeader := getClusterLeaderForAccount(c.ID)
	var clusterNodes []int

	// Determine cluster nodes based on expected leader
	if expectedLeader == 1 {
		clusterNodes = []int{1, 2, 3} // Cluster 1
	} else if expectedLeader == 4 {
		clusterNodes = []int{4, 5, 6} // Cluster 2
	} else if expectedLeader == 7 {
		clusterNodes = []int{7, 8, 9} // Cluster 3
	} else {
		clusterNodes = []int{1, 2, 3} // Default to Cluster 1
	}

	// Try to query nodes ONLY within the correct cluster
	for _, nodeID := range clusterNodes {
		// Skip if node doesn't exist in addresses
		if _, exists := c.NodeAddresses[nodeID]; !exists {
			continue
		}

		err := c.ConnectToNode(nodeID)
		if err != nil {
			continue
		}

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second) // RPC Communication: 2s
		client := c.Connections[nodeID]

		response, err := client.GetLeader(ctx, &pb.GetLeaderRequest{})
		cancel()

		if err != nil {
			fmt.Printf("[Client %s] Failed to query node %d: %v\n", c.ID, nodeID, err)
			continue
		}

		leaderID := int(response.LeaderId)
		fmt.Printf("[Client %s] Node %d reports current leader is node %d\n", c.ID, nodeID, leaderID)

		// Update current leader
		c.mu.Lock()
		c.CurrentLeader = leaderID
		c.mu.Unlock()

		return leaderID, nil
	}

	// If we couldn't discover leader within the cluster, default to expected cluster leader
	fmt.Printf("[Client %s]  Failed to discover leader, defaulting to node %d\n", c.ID, expectedLeader)
	return expectedLeader, fmt.Errorf("failed to discover leader from any node in cluster")
}

// SendTransaction sends a transaction request to the current leader
func (c *Client) SendTransaction(sender, receiver string, amount int) error {
	// Start timing the request
	startTime := time.Now()

	fmt.Printf("[Client %s] Sending transaction: %s -> %s, amount: %d\n",
		c.ID, sender, receiver, amount)

	transaction := &pb.Transaction{
		Sender:   sender,
		Receiver: receiver,
		Amount:   int32(amount),
	}

	c.mu.Lock()
	// Use Unix timestamp in milliseconds for proper timestamping
	timestamp := time.Now().UnixMilli()
	// Ensure monotonically increasing timestamps (in case of very fast operations)
	if timestamp <= c.LastTimestamp {
		timestamp = c.LastTimestamp + 1
	}
	c.LastTimestamp = timestamp
	currentLeader := c.CurrentLeader
	c.mu.Unlock()

	request := &pb.ClientRequest{
		Transaction: transaction,
		Timestamp:   timestamp,
		ClientId:    c.ID,
		RequestType: "REQUEST",
	}

	// Try current leader first with timeout
	err := c.ConnectToNode(currentLeader)
	if err != nil {
		fmt.Printf("[Client %s] Failed to connect to leader %d: %v, trying leader discovery...\n", c.ID, currentLeader, err)

		// Try to discover the current leader
		discoveredLeader, discErr := c.DiscoverLeader()
		if discErr == nil {
			currentLeader = discoveredLeader
			err = c.ConnectToNode(currentLeader)
			if err == nil {
				fmt.Printf("[Client %s] Successfully connected to discovered leader %d\n", c.ID, currentLeader)
			}
		}

		// If still failing, broadcast
		if err != nil {
			fmt.Printf("[Client %s] Leader discovery failed, broadcasting...\n", c.ID)
			return c.broadcastTransaction(request, startTime)
		}
	}

	fmt.Printf("[Client %s] Sending to leader %d (timeout: 3s)\n", c.ID, currentLeader)

	// Client-side timeout: 3 seconds (Client Requests)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	client := c.Connections[currentLeader]
	reply, err := client.HandleClientRequest(ctx, request)

	if err != nil {
		// Check if this is a consensus failure
		if strings.Contains(err.Error(), "failed to reach consensus") {
			// Return consensus failure silently for retry queue
			return fmt.Errorf("CONSENSUS_FAILURE: %v", err)
		}

		// Timeout or leader failure - try to discover new leader first
		fmt.Printf("[Client %s] Leader %d timeout/failed: %v\n", c.ID, currentLeader, err)
		fmt.Printf("[Client %s] Attempting to discover new leader...\n", c.ID)

		// Try leader discovery before broadcasting
		discoveredLeader, discErr := c.DiscoverLeader()
		if discErr == nil && discoveredLeader != currentLeader {
			fmt.Printf("[Client %s] New leader discovered: %d, retrying...\n", c.ID, discoveredLeader)

			// Retry with new leader
			err := c.ConnectToNode(discoveredLeader)
			if err == nil {
				ctx2, cancel2 := context.WithTimeout(context.Background(), 3*time.Second) // Client Requests: 3s
				defer cancel2()

				client2 := c.Connections[discoveredLeader]
				reply2, err2 := client2.HandleClientRequest(ctx2, request)

				if err2 == nil {
					c.mu.Lock()
					c.CurrentLeader = int(reply2.LeaderId)
					c.mu.Unlock()

					// Record the request completion time for benchmarking
					duration := time.Since(startTime)
					c.benchStats.RecordRequest(duration)

					fmt.Printf("[Client %s] Transaction result: %s from leader %d\n",
						c.ID, reply2.Result, reply2.LeaderId)
					return nil
				}
			}
		}

		// If discovery/retry failed, broadcast to all nodes
		fmt.Printf("[Client %s] Broadcasting to all nodes due to leader failure...\n", c.ID)
		return c.broadcastTransaction(request, startTime)
	}

	c.mu.Lock()
	c.CurrentLeader = int(reply.LeaderId)
	c.mu.Unlock()

	// Record the request completion time for benchmarking (silently in background)
	duration := time.Since(startTime)
	c.benchStats.RecordRequest(duration)

	fmt.Printf("[Client %s] SUCCESS Transaction result: %s from leader %d\n",
		c.ID, reply.Result, reply.LeaderId)

	return nil
}

// isConsensusFailure checks if the error is due to lack of majority quorum
func isConsensusFailure(err error) bool {
	if err == nil {
		return false
	}
	errMsg := err.Error()
	return strings.Contains(errMsg, "CONSENSUS_FAILURE") ||
		strings.Contains(errMsg, "failed to reach consensus") ||
		strings.Contains(errMsg, "Failed to get majority")
}

// broadcastTransaction broadcasts transaction to nodes in the correct cluster when leader is unknown
func (c *Client) broadcastTransaction(request *pb.ClientRequest, startTime time.Time) error {
	// Determine which cluster nodes to broadcast to based on client ID
	expectedLeader := getClusterLeaderForAccount(c.ID)
	var clusterNodes []int

	if expectedLeader == 1 {
		clusterNodes = []int{1, 2, 3} // Cluster 1
	} else if expectedLeader == 4 {
		clusterNodes = []int{4, 5, 6} // Cluster 2
	} else if expectedLeader == 7 {
		clusterNodes = []int{7, 8, 9} // Cluster 3
	} else {
		clusterNodes = []int{1, 2, 3} // Default to Cluster 1
	}

	fmt.Printf("[Client %s] Broadcasting transaction to cluster nodes %v\n", c.ID, clusterNodes)

	for _, nodeID := range clusterNodes {
		err := c.ConnectToNode(nodeID)
		if err != nil {
			continue
		}

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second) // Client Requests: 3s
		client := c.Connections[nodeID]
		reply, err := client.HandleClientRequest(ctx, request)
		cancel()

		if err == nil {
			c.mu.Lock()
			c.CurrentLeader = int(reply.LeaderId)
			c.mu.Unlock()

			// Record the request completion time for benchmarking
			duration := time.Since(startTime)
			c.benchStats.RecordRequest(duration)

			fmt.Printf("[Client %s] Response from node %d: %s, leader is %d\n",
				c.ID, nodeID, reply.Result, reply.LeaderId)
			return nil
		}

		fmt.Printf("[Client %s] Node %d failed: %v\n", c.ID, nodeID, err)
	}

	return fmt.Errorf("failed to contact any node")
}

// Transaction represents a parsed transaction
type Transaction struct {
	Sender       string
	Receiver     string
	Amount       int
	IsReadOnly   bool // True for balance queries (sender only)
	IsFailCmd    bool // True for F(ni) commands
	IsRecoverCmd bool // True for R(ni) commands
	NodeID       int  // Node ID for F/R commands
	IsLeaderFail bool // True if this is an LF marker (legacy)
}

// TestSet represents a set of transactions for testing
type TestSet struct {
	SetNumber    int
	Transactions []Transaction
	LiveNodes    []int
}

// LoadTestCases loads test cases from CSV file
func LoadTestCases(filename string) ([]TestSet, error) {
	fmt.Printf("[TestLoader] Loading test cases from %s\n", filename)

	file, err := os.Open(filename)
	if err != nil {
		return nil, fmt.Errorf("failed to open file: %v", err)
	}
	defer file.Close()

	reader := csv.NewReader(file)
	reader.FieldsPerRecord = -1

	var testSets []TestSet
	var currentSet *TestSet

	for {
		record, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("failed to read CSV: %v", err)
		}

		if len(record) < 2 {
			continue
		}

		// Check if this is a new set
		if record[0] != "" {
			setNum, err := strconv.Atoi(record[0])
			if err != nil {
				continue
			}

			if currentSet != nil {
				testSets = append(testSets, *currentSet)
			}

			// Parse live nodes
			var liveNodes []int
			if len(record) > 2 && record[2] != "" {
				nodeStr := strings.Trim(record[2], "[]")
				nodeStrs := strings.Split(nodeStr, ",")
				for _, ns := range nodeStrs {
					ns = strings.TrimSpace(ns)
					ns = strings.TrimPrefix(ns, "n")
					if nodeID, err := strconv.Atoi(ns); err == nil {
						liveNodes = append(liveNodes, nodeID)
					}
				}
			}

			currentSet = &TestSet{
				SetNumber:    setNum,
				Transactions: make([]Transaction, 0),
				LiveNodes:    liveNodes,
			}
		}

		// Parse transaction or LF marker
		if record[1] != "" {
			if record[1] == "LF" {
				// Leader failure marker
				if currentSet != nil {
					currentSet.Transactions = append(currentSet.Transactions, Transaction{
						IsLeaderFail: true,
					})
				}
			} else {
				transaction := parseTransaction(record[1])
				if transaction != nil && currentSet != nil {
					currentSet.Transactions = append(currentSet.Transactions, *transaction)
				}
			}
		}
	}

	if currentSet != nil {
		testSets = append(testSets, *currentSet)
	}

	fmt.Printf("[TestLoader] Loaded %d test sets\n", len(testSets))
	return testSets, nil
}

// parseTransaction parses various transaction formats:
// - (sender, receiver, amount) for transfer
// - (sender) for read-only balance query
// - F(ni) for node failure
// - R(ni) for node recovery
func parseTransaction(transStr string) *Transaction {
	transStr = strings.TrimSpace(transStr)

	// Check for F(ni) command
	if strings.HasPrefix(transStr, "F(") && strings.HasSuffix(transStr, ")") {
		nodeStr := strings.TrimPrefix(transStr, "F(")
		nodeStr = strings.TrimSuffix(nodeStr, ")")
		nodeStr = strings.TrimPrefix(nodeStr, "n")
		nodeID, err := strconv.Atoi(nodeStr)
		if err == nil {
			return &Transaction{
				IsFailCmd: true,
				NodeID:    nodeID,
			}
		}
	}

	// Check for R(ni) command
	if strings.HasPrefix(transStr, "R(") && strings.HasSuffix(transStr, ")") {
		nodeStr := strings.TrimPrefix(transStr, "R(")
		nodeStr = strings.TrimSuffix(nodeStr, ")")
		nodeStr = strings.TrimPrefix(nodeStr, "n")
		nodeID, err := strconv.Atoi(nodeStr)
		if err == nil {
			return &Transaction{
				IsRecoverCmd: true,
				NodeID:       nodeID,
			}
		}
	}

	// Parse standard transaction
	transStr = strings.Trim(transStr, "()")
	parts := strings.Split(transStr, ",")

	// Read-only transaction: (sender)
	if len(parts) == 1 {
		sender := strings.TrimSpace(parts[0])
		return &Transaction{
			Sender:     sender,
			IsReadOnly: true,
		}
	}

	// Transfer transaction: (sender, receiver, amount)
	if len(parts) == 3 {
		sender := strings.TrimSpace(parts[0])
		receiver := strings.TrimSpace(parts[1])
		amount, err := strconv.Atoi(strings.TrimSpace(parts[2]))
		if err != nil {
			return nil
		}

		return &Transaction{
			Sender:   sender,
			Receiver: receiver,
			Amount:   amount,
		}
	}

	return nil
}

// RunSingleTransaction executes a single transaction for testing
func RunSingleTransaction(nodeAddresses map[int]string, sender, receiver string, amount int) error {
	client := NewClient(sender, nodeAddresses)

	// Connect to node 1 (assumed leader)
	err := client.ConnectToNode(1)
	if err != nil {
		return fmt.Errorf("failed to connect: %v", err)
	}

	return client.SendTransaction(sender, receiver, amount)
}

// setNodeStatuses sets the active/inactive status for all nodes based on live nodes list
func setNodeStatuses(nodeAddresses map[int]string, liveNodes []int) error {
	fmt.Printf("\n=== Setting Node Statuses ===\n")

	// Create a map for quick lookup of live nodes
	liveNodesMap := make(map[int]bool)
	for _, nodeID := range liveNodes {
		liveNodesMap[nodeID] = true
	}

	// Set status for each node
	for nodeID, address := range nodeAddresses {
		isActive := liveNodesMap[nodeID]

		conn, err := grpc.Dial(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			fmt.Printf("❌ Failed to connect to node %d: %v\n", nodeID, err)
			continue
		}
		// Important: Close connection immediately, not with defer (defer in loop accumulates)

		client := pb.NewPaxosNodeClient(conn)
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second) // Client Requests: 3s

		req := &pb.SetNodeStatusRequest{
			IsActive: isActive,
		}

		res, err := client.SetNodeStatus(ctx, req)
		cancel()     // Cancel immediately
		conn.Close() // Close immediately

		if err != nil {
			fmt.Printf("{WARN} Failed to set status for node %d: %v\n", nodeID, err)
			continue
		}

		statusIcon := "🟢"
		statusText := "ACTIVE"
		if !isActive {
			statusIcon = "🔴"
			statusText = "INACTIVE"
		}

		fmt.Printf("%s Node %d: %s - %s\n", statusIcon, nodeID, statusText, res.Message)
	}

	fmt.Printf("Node status configuration completed\n\n")
	return nil
}

// flushSystemState calls FlushState RPC on all nodes to reset state between test sets
func flushSystemState(nodeAddresses map[int]string) error {
	var wg sync.WaitGroup
	errorChan := make(chan error, 9)

	for nodeID := 1; nodeID <= 9; nodeID++ {
		wg.Add(1)
		go func(nid int) {
			defer wg.Done()

			address, exists := nodeAddresses[nid]
			if !exists {
				errorChan <- fmt.Errorf("node %d address not found", nid)
				return
			}

			conn, err := grpc.Dial(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				errorChan <- fmt.Errorf("node %d: %v", nid, err)
				return
			}
			defer conn.Close()

			client := pb.NewPaxosNodeClient(conn)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			res, err := client.FlushState(ctx, &pb.FlushStateRequest{})
			if err != nil {
				errorChan <- fmt.Errorf("node %d: %v", nid, err)
				return
			}

			if !res.Success {
				errorChan <- fmt.Errorf("node %d: %s", nid, res.Message)
				return
			}

			fmt.Printf("  Node %d: State flushed\n", nid)
		}(nodeID)
	}

	wg.Wait()
	close(errorChan)

	// Collect errors
	var errors []string
	for err := range errorChan {
		errors = append(errors, err.Error())
	}

	if len(errors) > 0 {
		return fmt.Errorf("flush errors: %s", strings.Join(errors, "; "))
	}

	return nil
}

// getClusterForAccount determines which cluster maintains an account
// Returns cluster number (1, 2, or 3)
func getClusterForAccount(accountID int) int {
	shardMappingMu.RLock()
	defer shardMappingMu.RUnlock()
	
	// Check custom mapping first
	if cluster, exists := shardMapping[accountID]; exists {
		return cluster
	}
	
	// Fall back to default range-based mapping
	if accountID >= 1 && accountID <= 3000 {
		return 1
	} else if accountID >= 3001 && accountID <= 6000 {
		return 2
	} else if accountID >= 6001 && accountID <= 9000 {
		return 3
	}
	
	return 1 // Default
}

// getClusterLeaderForAccount determines which cluster leader to contact based on account ID
// Returns the leader node ID (1 for C1, 4 for C2, 7 for C3)
func getClusterLeaderForAccount(accountID string) int {
	// Parse as integer
	id, err := strconv.Atoi(accountID)
	if err != nil {
		return 1 // Default to cluster 1 leader
	}
	
	cluster := getClusterForAccount(id)
	
	// Map cluster to leader node ID
	switch cluster {
	case 1:
		return 1
	case 2:
		return 4
	case 3:
		return 7
	default:
		return 1
	}
}

// RunTestSet executes a complete test set with retry support
func RunTestSet(nodeAddresses map[int]string, testSet TestSet, clientInstances map[string]*Client, retryQueue *RetryQueue, globalBenchStats *BenchmarkStats, testSetStats *BenchmarkStats) error {
	fmt.Printf("\n=== Executing Test Set %d ===\n", testSet.SetNumber)
	fmt.Printf("Live nodes: %v\n", testSet.LiveNodes)
	fmt.Printf("Transactions: %d\n", len(testSet.Transactions))

	// Clear transaction history for new test set (keep only last set for resharding)
	transactionHistoryMu.Lock()
	transactionHistory = make([]ReshardTransaction, 0)
	transactionHistoryMu.Unlock()

	// Set node statuses before executing transactions
	err := setNodeStatuses(nodeAddresses, testSet.LiveNodes)
	if err != nil {
		fmt.Printf("Warning: Failed to set node statuses: %v\n", err)
	}

	// Small delay to ensure status propagation
	time.Sleep(100 * time.Millisecond) // Status propagation: 100ms (optimized)

	successCount := 0
	failureCount := 0
	consensusFailureCount := 0

	for i, trans := range testSet.Transactions {
		// Handle F(ni) - Node Failure command
		if trans.IsFailCmd {
			fmt.Printf("\n=== F(n%d) - Failing Node %d ===\n", trans.NodeID, trans.NodeID)
			conn, err := grpc.Dial(nodeAddresses[trans.NodeID], grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err == nil {
				client := pb.NewPaxosNodeClient(conn)
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second) // RPC Communication: 2s
				_, err := client.SetNodeStatus(ctx, &pb.SetNodeStatusRequest{IsActive: false})
				cancel()
				conn.Close()
				if err == nil {
					fmt.Printf("✓ Node %d set to INACTIVE\n", trans.NodeID)
				}
			}
			time.Sleep(100 * time.Millisecond) // Failure propagation: 100ms (optimized)
			continue
		}

		// Handle R(ni) - Node Recovery command
		if trans.IsRecoverCmd {
			fmt.Printf("\n=== R(n%d) - Recovering Node %d ===\n", trans.NodeID, trans.NodeID)
			conn, err := grpc.Dial(nodeAddresses[trans.NodeID], grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err == nil {
				client := pb.NewPaxosNodeClient(conn)
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second) // RPC Communication: 2s
				_, err := client.SetNodeStatus(ctx, &pb.SetNodeStatusRequest{IsActive: true})
				cancel()
				conn.Close()
				if err == nil {
					fmt.Printf("✓ Node %d set to ACTIVE\n", trans.NodeID)
				}
			}
			time.Sleep(100 * time.Millisecond) // Recovery propagation: 100ms (optimized)
			continue
		}

		// Handle Leader Failure (LF) marker
		if trans.IsLeaderFail {
			fmt.Printf("\n === LEADER FAILURE TRIGGERED ===\n")
			fmt.Printf("Simulating leader crash...\n")

			// Assume the first live node is the current leader
			// In a real system, this would be tracked, but for testing we use the first live node
			currentLeader := testSet.LiveNodes[0]

			fmt.Printf("Setting node %d (current leader) to INACTIVE\n", currentLeader)

			// Set the current leader to inactive
			conn, err := grpc.Dial(nodeAddresses[currentLeader], grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err == nil {
				client := pb.NewPaxosNodeClient(conn)
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second) // Client Requests: 3s
				client.SetNodeStatus(ctx, &pb.SetNodeStatusRequest{IsActive: false})
				cancel()
				conn.Close()
			}

			// Remove the failed leader from the live nodes list for subsequent transactions
			newLiveNodes := make([]int, 0)
			for _, nodeID := range testSet.LiveNodes {
				if nodeID != currentLeader {
					newLiveNodes = append(newLiveNodes, nodeID)
				}
			}
			testSet.LiveNodes = newLiveNodes

			fmt.Printf("Leader failure simulated. Remaining live nodes: %v\n", testSet.LiveNodes)
			fmt.Printf("⏱️  Waiting for other nodes to detect failure and start election...\n")

			// Wait for leader election to occur
			// Leader Detection: 2s + Election Coordination: ~2s
			time.Sleep(4 * time.Second)

			fmt.Printf(" Leader election should be complete. Continuing with transactions...\n\n")
			continue
		}

		// Handle read-only transaction (balance query)
		if trans.IsReadOnly {
			fmt.Printf("Transaction %d/%d: Balance query for %s\n",
				i+1, len(testSet.Transactions), trans.Sender)

			// Determine which cluster leader to query
			leaderNode := getClusterLeaderForAccount(trans.Sender)
			conn, err := grpc.Dial(nodeAddresses[leaderNode], grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err == nil {
				client := pb.NewPaxosNodeClient(conn)
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				res, err := client.GetBalance(ctx, &pb.BalanceRequest{})
				cancel()
				conn.Close()
				if err == nil && res.Balances != nil {
					if balance, exists := res.Balances[trans.Sender]; exists {
						fmt.Printf("[Client %s] SUCCESS: Balance = %d\n", trans.Sender, balance)
					} else {
						fmt.Printf("[Client %s] Account not found\n", trans.Sender)
					}
				} else {
					fmt.Printf("[Client %s] Error querying balance: %v\n", trans.Sender, err)
				}
			} else {
				fmt.Printf("[Client %s] Failed to connect: %v\n", trans.Sender, err)
			}
			continue
		}

		fmt.Printf("Transaction %d/%d: (%s->%s,%d)\n",
			i+1, len(testSet.Transactions), trans.Sender, trans.Receiver, trans.Amount)

		// Track transaction for resharding analysis (read-write only)
		senderID, _ := strconv.Atoi(trans.Sender)
		receiverID, _ := strconv.Atoi(trans.Receiver)
		if senderID > 0 && receiverID > 0 {
			transactionHistoryMu.Lock()
			transactionHistory = append(transactionHistory, ReshardTransaction{
				Sender:      senderID,
				Receiver:    receiverID,
				IsReadWrite: true,
			})
			transactionHistoryMu.Unlock()
		}

		// Get or create client instance (maintain state across transactions)
		client, exists := clientInstances[trans.Sender]
		if !exists {
			client = NewClient(trans.Sender, nodeAddresses)
			clientInstances[trans.Sender] = client
		}

		// Determine correct cluster leader based on sender account
		clusterLeader := getClusterLeaderForAccount(trans.Sender)

		// Update client's current leader to the correct cluster leader
		client.mu.Lock()
		client.CurrentLeader = clusterLeader
		client.mu.Unlock()

		// Check if cluster leader is in live nodes list
		isLeaderLive := false
		for _, nodeID := range testSet.LiveNodes {
			if nodeID == clusterLeader {
				isLeaderLive = true
				break
			}
		}

		// Try to connect to the correct cluster leader first
		connected := false
		if isLeaderLive {
			if client.ConnectToNode(clusterLeader) == nil {
				connected = true
			}
		}

		// If leader unavailable, try other nodes in the same cluster
		if !connected {
			// Determine cluster range for sender
			var clusterNodes []int
			if clusterLeader == 1 {
				clusterNodes = []int{1, 2, 3}
			} else if clusterLeader == 4 {
				clusterNodes = []int{4, 5, 6}
			} else {
				clusterNodes = []int{7, 8, 9}
			}

			for _, nodeID := range clusterNodes {
				// Check if node is live
				for _, liveNode := range testSet.LiveNodes {
					if liveNode == nodeID && client.ConnectToNode(nodeID) == nil {
						connected = true
						break
					}
				}
				if connected {
					break
				}
			}
		}

		if !connected {
			fmt.Printf("❌ Failed to connect to cluster nodes for account %s\n", trans.Sender)
			failureCount++
			// Add to retry queue for background processing
			if retryQueue != nil {
				// This is a skip (no reply), retry it
				retryQueue.AddFailedTransaction(trans.Sender, trans.Receiver, trans.Amount, trans.Sender, false)
			}
			continue
		}

		err := client.SendTransaction(trans.Sender, trans.Receiver, trans.Amount)
		if err != nil {
			// Check if it's an explicit abort (per Q&A: don't retry aborted transactions)
			isAborted := strings.Contains(err.Error(), "aborted") || strings.Contains(err.Error(), "ABORT")

			// Check if it's a consensus failure (skip - should retry)
			if isConsensusFailure(err) {
				consensusFailureCount++
				// Add to retry queue for background retry (skip = retry)
				if retryQueue != nil {
					retryQueue.AddFailedTransaction(trans.Sender, trans.Receiver, trans.Amount, trans.Sender, false)
				}
			} else if isAborted {
				// Transaction was aborted - don't retry per Q&A
				fmt.Printf(" TRANSACTION ABORTED (will not retry): %v\n", err)
				failureCount++
			} else {
				// Other failure - retry it (skip)
				fmt.Printf(" TRANSACTION FAILED: %v\n", err)
				failureCount++
				if retryQueue != nil {
					retryQueue.AddFailedTransaction(trans.Sender, trans.Receiver, trans.Amount, trans.Sender, false)
				}
			}
		} else {
			successCount++
		}

		// No artificial delay - process transactions as fast as possible
	}

	// Print summary
	fmt.Printf("\n Test Set %d Summary:\n", testSet.SetNumber)
	fmt.Printf("    Successful: %d\n", successCount)
	fmt.Printf("    Failures: %d\n", failureCount)

	// Aggregate benchmark stats from all clients in this test set to global and test-set stats
	for _, client := range clientInstances {
		count, _, _, _ := client.benchStats.GetStats()
		if count > 0 {
			client.benchStats.mu.Lock()
			for _, duration := range client.benchStats.requestTimes {
				globalBenchStats.RecordRequest(duration)
				testSetStats.RecordRequest(duration)
			}
			client.benchStats.mu.Unlock()
		}
	}

	fmt.Printf("Test set %d completed\n", testSet.SetNumber)
	return nil
}

// runBenchmarkWorkload runs the SmallBank benchmark workload generator
func runBenchmarkWorkload(nodeAddresses map[int]string) {
	scanner := bufio.NewScanner(os.Stdin)

	fmt.Println("\n" + strings.Repeat("=", 70))
	fmt.Println("SMALLBANK BENCHMARK - WORKLOAD GENERATOR")
	fmt.Println(strings.Repeat("=", 70))
	fmt.Println("\nThis benchmark generates synthetic workload for testing distributed")
	fmt.Println("transaction processing with configurable parameters.")

	// Get number of transactions
	fmt.Print("\nNumber of transactions to generate [default: 50]: ")
	scanner.Scan()
	numTxStr := scanner.Text()
	numTransactions := 50
	if numTxStr != "" {
		if n, err := strconv.Atoi(numTxStr); err == nil && n > 0 {
			numTransactions = n
		}
	}

	// Get read-only percentage
	fmt.Print("Percentage of read-only transactions (0-100) [default: 20]: ")
	scanner.Scan()
	readOnlyStr := scanner.Text()
	readOnlyPct := 20.0
	if readOnlyStr != "" {
		if pct, err := strconv.ParseFloat(readOnlyStr, 64); err == nil && pct >= 0 && pct <= 100 {
			readOnlyPct = pct
		}
	}
	readOnlyRatio := readOnlyPct / 100.0

	// Get intra-shard percentage
	fmt.Print("Percentage of intra-shard transactions (0-100) [default: 70]: ")
	scanner.Scan()
	intraShardStr := scanner.Text()
	intraShardPct := 70.0
	if intraShardStr != "" {
		if pct, err := strconv.ParseFloat(intraShardStr, 64); err == nil && pct >= 0 && pct <= 100 {
			intraShardPct = pct
		}
	}
	intraShardRatio := intraShardPct / 100.0

	// Get skewness parameter
	fmt.Print("Skewness parameter (0.0-1.0, higher=more hotkeys) [default: 0.5]: ")
	scanner.Scan()
	skewnessStr := scanner.Text()
	skewness := 0.5
	if skewnessStr != "" {
		if s, err := strconv.ParseFloat(skewnessStr, 64); err == nil && s >= 0 && s <= 1 {
			skewness = s
		}
	}

	// Get distribution type
	fmt.Print("Distribution type (uniform/skewed) [default: skewed]: ")
	scanner.Scan()
	distribution := scanner.Text()
	if distribution == "" {
		distribution = "skewed"
	}
	if distribution != "uniform" && distribution != "skewed" {
		fmt.Println("Invalid distribution, using 'skewed'")
		distribution = "skewed"
	}

	fmt.Println("\n" + strings.Repeat("=", 70))
	fmt.Println("BENCHMARK CONFIGURATION")
	fmt.Println(strings.Repeat("=", 70))
	fmt.Printf("Total Transactions: %d\n", numTransactions)
	fmt.Printf("Read-Only: %.1f%%\n", readOnlyPct)
	fmt.Printf("Read-Write: %.1f%%\n", 100-readOnlyPct)
	fmt.Printf("Intra-Shard: %.1f%%\n", intraShardPct)
	fmt.Printf("Cross-Shard: %.1f%%\n", (100-readOnlyPct)*(100-intraShardPct)/100)
	fmt.Printf("Skewness: %.2f\n", skewness)
	fmt.Printf("Distribution: %s\n", distribution)
	fmt.Println(strings.Repeat("=", 70))

	// Create benchmark instance
	benchmark := NewSmallBankBenchmark(readOnlyRatio, intraShardRatio, skewness, distribution)

	// Generate workload
	fmt.Println("\nGenerating workload...")
	workload := benchmark.GenerateWorkload(numTransactions)

	fmt.Printf("✓ Generated %d transactions\n", len(workload))

	// Preview first few transactions
	fmt.Println("\nPreview (first 10 transactions):")
	previewCount := 10
	if len(workload) < previewCount {
		previewCount = len(workload)
	}
	for i := 0; i < previewCount; i++ {
		txType := "Transfer"
		if !strings.Contains(workload[i], ",") {
			txType = "Balance"
		} else if strings.Count(workload[i], ",") == 2 {
			parts := strings.Split(workload[i], ",")
			sender, _ := strconv.Atoi(parts[0])
			receiver, _ := strconv.Atoi(parts[1])
			if (sender <= 3000 && receiver <= 3000) ||
				(sender > 3000 && sender <= 6000 && receiver > 3000 && receiver <= 6000) ||
				(sender > 6000 && receiver > 6000) {
				txType = "Intra-Shard"
			} else {
				txType = "Cross-Shard"
			}
		}
		fmt.Printf("  %2d. (%s) %s\n", i+1, txType, workload[i])
	}
	if len(workload) > previewCount {
		fmt.Printf("  ... and %d more transactions\n", len(workload)-previewCount)
	}

	// Ask if user wants to run the workload
	fmt.Print("\nRun this workload now? (y/n) [default: n]: ")
	scanner.Scan()
	runNow := scanner.Text()

	if strings.ToLower(runNow) == "y" || strings.ToLower(runNow) == "yes" {
		fmt.Println("\n" + strings.Repeat("=", 70))
		fmt.Println("EXECUTING BENCHMARK WORKLOAD")
		fmt.Println(strings.Repeat("=", 70))

		// Initialize all nodes
		fmt.Println("\nInitializing all nodes...")
		allNodes := []int{1, 2, 3, 4, 5, 6, 7, 8, 9}
		setNodeStatuses(nodeAddresses, allNodes)
		time.Sleep(1 * time.Second)

		// Flush system state
		fmt.Println("Flushing system state...")
		err := flushSystemState(nodeAddresses)
		if err != nil {
			fmt.Printf("Warning: Failed to flush state: %v\n", err)
		}
		time.Sleep(500 * time.Millisecond)

		// Create client instances and stats trackers
		clientInstances := make(map[string]*Client)
		benchStats := NewBenchmarkStats()
		startTime := time.Now()

		// Execute transactions
		successCount := 0
		failureCount := 0

		for i, txStr := range workload {
			fmt.Printf("\rProgress: %d/%d transactions", i+1, len(workload))

			// Parse transaction
			if !strings.Contains(txStr, ",") {
				// Read-only balance query
				sender := txStr
				leaderNode := getClusterLeaderForAccount(sender)
				conn, err := grpc.Dial(nodeAddresses[leaderNode], grpc.WithTransportCredentials(insecure.NewCredentials()))
				if err == nil {
					client := pb.NewPaxosNodeClient(conn)
					ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
					_, err := client.GetBalance(ctx, &pb.BalanceRequest{})
					cancel()
					conn.Close()
					if err == nil {
						successCount++
					} else {
						failureCount++
					}
				} else {
					failureCount++
				}
			} else {
				// Transfer transaction
				parts := strings.Split(txStr, ",")
				if len(parts) == 3 {
					sender := parts[0]
					receiver := parts[1]
					amount, _ := strconv.Atoi(parts[2])

					// Get or create client
					client, exists := clientInstances[sender]
					if !exists {
						client = NewClient(sender, nodeAddresses)
						clientInstances[sender] = client
					}

					err := client.SendTransaction(sender, receiver, amount)
					if err == nil {
						successCount++
					} else {
						failureCount++
					}
				}
			}

			time.Sleep(100 * time.Millisecond) // Small delay between transactions
		}

		fmt.Println() // New line after progress

		// Aggregate stats
		for _, client := range clientInstances {
			count, _, _, _ := client.benchStats.GetStats()
			if count > 0 {
				client.benchStats.mu.Lock()
				for _, duration := range client.benchStats.requestTimes {
					benchStats.RecordRequest(duration)
				}
				client.benchStats.mu.Unlock()
			}
		}

		totalDuration := time.Since(startTime)

		// Display results
		fmt.Println("\n" + strings.Repeat("=", 70))
		fmt.Println("BENCHMARK RESULTS")
		fmt.Println(strings.Repeat("=", 70))
		fmt.Printf("Total Transactions: %d\n", len(workload))
		fmt.Printf("Successful: %d (%.1f%%)\n", successCount, float64(successCount)*100/float64(len(workload)))
		fmt.Printf("Failed: %d (%.1f%%)\n", failureCount, float64(failureCount)*100/float64(len(workload)))
		fmt.Printf("Total Time: %v\n", totalDuration)

		count, avgTime, minTime, maxTime := benchStats.GetStats()
		if count > 0 {
			throughput := float64(count) / totalDuration.Seconds()
			fmt.Printf("\nPERFORMANCE METRICS:\n")
			fmt.Printf("  Throughput: %.2f txn/s\n", throughput)
			fmt.Printf("  Average Latency: %v\n", avgTime)
			fmt.Printf("  Min Latency: %v\n", minTime)
			fmt.Printf("  Max Latency: %v\n", maxTime)
		}

		fmt.Println(strings.Repeat("=", 70))

		// Show statistics
		fmt.Println("\nBENCHMARK STATISTICS:")
		stats := benchmark.GetStatistics()
		for key, value := range stats {
			fmt.Printf("  %s: %v\n", key, value)
		}
		fmt.Println(strings.Repeat("=", 70))

	} else {
		fmt.Println("\nWorkload not executed. You can save these parameters for later use.")
	}
}

// Example main function for client testing
func main() {
	// Create logs directory and setup logging
	os.MkdirAll("logs", 0755)
	logFile, err := os.OpenFile("logs/client.log", os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err == nil {
		// Set up multi-writer to write to both console and file
		mw := io.MultiWriter(os.Stdout, logFile)
		log.SetOutput(mw)
		fmt.Println("[Client] Logging to logs/client.log")
		defer logFile.Close()
	}

	nodeAddresses := map[int]string{
		1: "localhost:9001",
		2: "localhost:9002",
		3: "localhost:9003",
		4: "localhost:9004",
		5: "localhost:9005",
		6: "localhost:9006",
		7: "localhost:9007",
		8: "localhost:9008",
		9: "localhost:9009",
	}

	if len(os.Args) < 2 {
		fmt.Println("Usage: go run client.go <command> [args]")
		fmt.Println("Commands:")
		fmt.Println("  single <sender> <receiver> <amount>")
		fmt.Println("  test <csv_file>")
		fmt.Println("  benchmark")
		return
	}

	command := os.Args[1]

	switch command {
	case "single":
		if len(os.Args) != 5 {
			fmt.Println("Usage: go run client.go single <sender> <receiver> <amount>")
			return
		}

		sender := os.Args[2]
		receiver := os.Args[3]
		amount, err := strconv.Atoi(os.Args[4])
		if err != nil {
			fmt.Printf("Invalid amount: %v\n", err)
			return
		}

		err = RunSingleTransaction(nodeAddresses, sender, receiver, amount)
		if err != nil {
			log.Printf("Transaction failed: %v", err)
		}

	case "test":
		if len(os.Args) != 3 {
			fmt.Println("Usage: go run client.go test <csv_file>")
			return
		}

		csvFile := os.Args[2]
		testSets, err := LoadTestCases(csvFile)
		if err != nil {
			log.Printf("Failed to load test cases: %v", err)
			return
		}

		// Initialize all nodes to active state at the beginning
		fmt.Println("\n=== Initializing All Nodes to Active State ===")
		allNodes := []int{1, 2, 3, 4, 5, 6, 7, 8, 9}
		setNodeStatuses(nodeAddresses, allNodes)
		time.Sleep(1 * time.Second)

		// Reset all balances to initial value of 10 (as per project spec)
		fmt.Println("\n=== Resetting All Balances to Initial Value (10 units) ===")
		err = flushSystemState(nodeAddresses)
		if err != nil {
			fmt.Printf("Warning: Failed to reset balances: %v\n", err)
		} else {
			fmt.Println("✓ All balances reset to 10 units")
		}
		time.Sleep(500 * time.Millisecond)

		// Create retry queue for failed transactions (max 50 retries per transaction)
		// Per Q&A: Retries should NOT continue across test set boundaries
		retryQueue := NewRetryQueue(nodeAddresses, 100, 10) // Buffer=100, MaxRetries=10 (reduced to prevent endless loops)
		defer retryQueue.Stop()                             // Ensure workers are stopped on exit

		// Create a map to maintain client instances across all test sets
		clientInstances := make(map[string]*Client)

		// Create global benchmark stats tracker
		globalBenchStats := NewBenchmarkStats()

		for _, testSet := range testSets {
			// Start test set - enable retries
			retryQueue.StartTestSet()

			// Create per-test-set benchmark stats
			testSetStats := NewBenchmarkStats()

			err := RunTestSet(nodeAddresses, testSet, clientInstances, retryQueue, globalBenchStats, testSetStats)
			if err != nil {
				log.Printf("Test set %d failed: %v", testSet.SetNumber, err)
			}

			// End test set - stop all retries (per project spec: retries don't cross boundaries)
			retryQueue.EndTestSet()

			// Show interactive menu after each test set
			fmt.Printf("\n=== Test Set %d Completed ===\n", testSet.SetNumber)

			showInteractiveMenu(nodeAddresses, testSetStats)

			// FLUSH STATE before next test set (as per project spec)
			fmt.Println("\n=== FLUSHING SYSTEM STATE ===")
			err = flushSystemState(nodeAddresses)
			if err != nil {
				fmt.Printf("Warning: Failed to flush system state: %v\n", err)
			} else {
				fmt.Println("✓ System state flushed successfully")
			}
			time.Sleep(500 * time.Millisecond)
		}

		fmt.Println("\n" + strings.Repeat("=", 60))
		fmt.Println("All test sets completed!")

		// Display benchmark results
		count, avgTime, minTime, maxTime := globalBenchStats.GetStats()
		if count > 0 {
			fmt.Println(strings.Repeat("=", 60))
			fmt.Println("BENCHMARK RESULTS")
			fmt.Println(strings.Repeat("=", 60))
			//fmt.Printf("Total requests processed: %d\n", count)
			fmt.Printf("Average time per request: %v\n", avgTime)
			fmt.Printf("Minimum time per request: %v\n", minTime)
			fmt.Printf("Maximum time per request: %v\n", maxTime)
			fmt.Println(strings.Repeat("=", 60))
		}

	case "benchmark":
		runBenchmarkWorkload(nodeAddresses)

	default:
		fmt.Printf("Unknown command: %s\n", command)
	}
}

// showInteractiveMenu displays a menu for additional operations
func showInteractiveMenu(nodeAddresses map[int]string, testSetStats *BenchmarkStats) {
	scanner := bufio.NewScanner(os.Stdin)
	for {
		// Show the menu
		fmt.Println("\nSelect an option:")
		fmt.Println("1. PrintDB - Show modified account balances from all nodes")
		fmt.Println("2. PrintBalance - Get balance for a specific client ID")
		fmt.Println("3. PrintView - Get NEW-VIEW history from all servers")
		fmt.Println("4. Performance - Show throughput and latency metrics")
		fmt.Println("5. PrintReshard - Analyze and optimize data sharding")
		fmt.Println("6. Continue to next test set")

		// Read user input
		scanner.Scan()
		input := scanner.Text()

		// Handle the input
		switch input {
		case "1":
			printDB(nodeAddresses)
		case "2":
			// Get client ID from user
			fmt.Print("Enter client ID (account ID): ")
			scanner.Scan()
			clientID := scanner.Text()
			if clientID == "" {
				fmt.Println("Invalid client ID. Please enter a valid account ID.")
				continue
			}
			printBalance(nodeAddresses, clientID)
		case "3":
			printView(nodeAddresses)
		case "4":
			printPerformance(testSetStats)
		case "5":
			printReshard(nodeAddresses)
		case "6":
			fmt.Println("Continuing to next test set...")
			return
		default:
			fmt.Println("Invalid selection. Please choose a valid option.")
		}
	}
}

// printDB shows modified account balances (balance != 10) from all nodes in parallel
func printDB(serverAddresses map[int]string) {
	fmt.Println("\n" + strings.Repeat("=", 70))
	fmt.Println("PrintDB - MODIFIED ACCOUNT BALANCES FROM ALL NODES")
	fmt.Println(strings.Repeat("=", 70))

	type nodeResult struct {
		nodeID   int
		balances map[string]int32
		err      error
	}

	results := make(chan nodeResult, 9)

	// Query all 9 nodes in parallel
	for nodeID := 1; nodeID <= 9; nodeID++ {
		go func(nid int) {
			address, exists := serverAddresses[nid]
			if !exists {
				results <- nodeResult{nodeID: nid, err: fmt.Errorf("node not found")}
				return
			}

			conn, err := grpc.Dial(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				results <- nodeResult{nodeID: nid, err: err}
				return
			}
			defer conn.Close()

			client := pb.NewPaxosNodeClient(conn)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			req := &pb.BalanceRequest{}
			res, err := client.GetBalance(ctx, req)

			if err != nil {
				results <- nodeResult{nodeID: nid, err: err}
				return
			}

			results <- nodeResult{nodeID: nid, balances: res.Balances, err: nil}
		}(nodeID)
	}

	// Collect results and display
	nodeResults := make(map[int]map[string]int32)
	for i := 0; i < 9; i++ {
		result := <-results
		if result.err == nil {
			nodeResults[result.nodeID] = result.balances
		}
	}

	// Display results for each node (in order)
	for nodeID := 1; nodeID <= 9; nodeID++ {
		balances, exists := nodeResults[nodeID]
		if !exists {
			fmt.Printf("\n[Node %d] ERROR: Could not retrieve data\n", nodeID)
			continue
		}

		// Filter to show only modified accounts (balance != 10)
		modifiedAccounts := make(map[string]int32)
		for accountID, balance := range balances {
			if balance != 10 {
				modifiedAccounts[accountID] = balance
			}
		}

		fmt.Printf("\n[Node %d] Modified Accounts: ", nodeID)
		if len(modifiedAccounts) == 0 {
			fmt.Println("None")
		} else {
			fmt.Printf("%d accounts\n", len(modifiedAccounts))
			// Sort and display
			var accountIDs []string
			for accountID := range modifiedAccounts {
				accountIDs = append(accountIDs, accountID)
			}
			// Simple string sort
			for i := 0; i < len(accountIDs); i++ {
				for j := i + 1; j < len(accountIDs); j++ {
					if accountIDs[i] > accountIDs[j] {
						accountIDs[i], accountIDs[j] = accountIDs[j], accountIDs[i]
					}
				}
			}
			for _, accountID := range accountIDs {
				fmt.Printf("  %s: %d\n", accountID, modifiedAccounts[accountID])
			}
		}
	}
	fmt.Println("\n" + strings.Repeat("=", 70))
}

// printBalance shows balance for a specific client ID across all nodes in its cluster
func printBalance(serverAddresses map[int]string, clientID string) {
	fmt.Println("\n" + strings.Repeat("=", 70))
	fmt.Printf("PrintBalance(%s) - Balance across cluster nodes\n", clientID)
	fmt.Println(strings.Repeat("=", 70))

	// Determine which cluster this account belongs to
	var clusterNodes []int
	accountNum, err := strconv.Atoi(clientID)
	if err != nil {
		fmt.Printf("ERROR: Invalid account ID '%s'. Account ID must be a number between 1-9000.\n", clientID)
		fmt.Println(strings.Repeat("=", 70))
		return
	}

	if accountNum >= 1 && accountNum <= 3000 {
		clusterNodes = []int{1, 2, 3}
	} else if accountNum >= 3001 && accountNum <= 6000 {
		clusterNodes = []int{4, 5, 6}
	} else if accountNum >= 6001 && accountNum <= 9000 {
		clusterNodes = []int{7, 8, 9}
	} else {
		fmt.Printf("ERROR: Account ID %d out of range. Valid range is 1-9000.\n", accountNum)
		fmt.Println(strings.Repeat("=", 70))
		return
	}

	type balanceResult struct {
		nodeID  int
		balance int32
		err     error
	}

	results := make(chan balanceResult, len(clusterNodes))

	// Query nodes in parallel
	for _, nodeID := range clusterNodes {
		go func(nid int) {
			address, exists := serverAddresses[nid]
			if !exists {
				results <- balanceResult{nodeID: nid, err: fmt.Errorf("node not found")}
				return
			}

			conn, err := grpc.Dial(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				results <- balanceResult{nodeID: nid, err: err}
				return
			}
			defer conn.Close()

			client := pb.NewPaxosNodeClient(conn)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			req := &pb.BalanceRequest{}
			res, err := client.GetBalance(ctx, req)

			if err != nil {
				results <- balanceResult{nodeID: nid, err: err}
				return
			}

			balance, exists := res.Balances[clientID]
			if !exists {
				results <- balanceResult{nodeID: nid, err: fmt.Errorf("account not found")}
				return
			}

			results <- balanceResult{nodeID: nid, balance: balance, err: nil}
		}(nodeID)
	}

	// Collect and display results
	var output []string
	for i := 0; i < len(clusterNodes); i++ {
		result := <-results
		if result.err == nil {
			output = append(output, fmt.Sprintf("n%d : %d", result.nodeID, result.balance))
		} else {
			output = append(output, fmt.Sprintf("n%d : error", result.nodeID))
		}
	}

	// Sort output by node ID
	for i := 0; i < len(output); i++ {
		for j := i + 1; j < len(output); j++ {
			if output[i] > output[j] {
				output[i], output[j] = output[j], output[i]
			}
		}
	}

	fmt.Printf("Output: %s\n", strings.Join(output, ", "))
	fmt.Println(strings.Repeat("=", 70))
}

// printPerformance displays throughput and latency metrics for the current test set
// Throughput: transactions per second (measured from client sending request to receiving reply)
// Latency: average time per transaction (measured from client sending request to receiving reply)
func printPerformance(testSetStats *BenchmarkStats) {
	fmt.Println("\n" + strings.Repeat("=", 70))
	fmt.Println("PERFORMANCE METRICS - CURRENT TEST SET")
	fmt.Println(strings.Repeat("=", 70))

	// Get detailed statistics from the test set
	count, avgTime, minTime, maxTime := testSetStats.GetStats()

	if count == 0 {
		fmt.Println("No transactions processed in this test set.")
		fmt.Println(strings.Repeat("=", 70))
		return
	}

	// Calculate total time span (approximate based on request durations)
	// For throughput calculation, we need to consider the actual wall-clock time
	// Since we're measuring individual request times, we'll estimate throughput
	testSetStats.mu.Lock()
	totalDuration := time.Duration(0)
	for _, duration := range testSetStats.requestTimes {
		totalDuration += duration
	}
	testSetStats.mu.Unlock()

	// Calculate throughput (transactions per second)
	// Since transactions may overlap, we use average time as approximation
	var throughput float64
	if avgTime > 0 {
		// Throughput = number of transactions / total time
		// For concurrent execution, approximate using average time
		throughput = float64(count) / avgTime.Seconds()
	}

	fmt.Printf("Total Transactions Processed: %d\n", count)
	fmt.Printf("\nTHROUGHPUT:\n")
	fmt.Printf("  Transactions per second: %.2f txn/s\n", throughput)
	fmt.Printf("\nLATENCY:\n")
	fmt.Printf("  Average request time: %v\n", avgTime)
	fmt.Printf("  Minimum request time: %v\n", minTime)
	fmt.Printf("  Maximum request time: %v\n", maxTime)
	fmt.Printf("\nNOTE: Throughput and latency measured from client process\n")
	fmt.Printf("      (time from sending request to receiving reply)\n")
	fmt.Println(strings.Repeat("=", 70))
}

// printReshard displays resharding events
func printReshard(serverAddresses map[int]string) {
	fmt.Println("\n" + strings.Repeat("=", 80))
	fmt.Println("PrintReshard - ANALYZE AND OPTIMIZE DATA SHARDING")
	fmt.Println(strings.Repeat("=", 80))

	// Analyze transaction history and suggest resharding
	transactionHistoryMu.Lock()
	defer transactionHistoryMu.Unlock()

	if len(transactionHistory) == 0 {
		fmt.Println("No transactions in history. Nothing to reshard.")
		fmt.Println(strings.Repeat("=", 80))
		return
	}

	fmt.Printf("Analyzing %d transactions from last test set...\n\n", len(transactionHistory))

	// Count cross-shard transactions and account interactions
	type AccountPair struct {
		account1 int
		account2 int
	}
	
	edgeCount := make(map[AccountPair]int)
	accountCluster := make(map[int]int)
	
	// Build interaction graph
	for _, txn := range transactionHistory {
		if !txn.IsReadWrite {
			continue // Skip read-only
		}
		
		// Get current clusters
		cluster1 := getClusterForAccount(txn.Sender)
		cluster2 := getClusterForAccount(txn.Receiver)
		
		accountCluster[txn.Sender] = cluster1
		accountCluster[txn.Receiver] = cluster2
		
		// Count interaction (edge weight)
		pair := AccountPair{
			account1: min(txn.Sender, txn.Receiver),
			account2: max(txn.Sender, txn.Receiver),
		}
		edgeCount[pair]++
	}
	
	// Count current cross-shard transactions
	crossShardCount := 0
	for pair, count := range edgeCount {
		cluster1 := getClusterForAccount(pair.account1)
		cluster2 := getClusterForAccount(pair.account2)
		if cluster1 != cluster2 {
			crossShardCount += count
		}
	}
	
	fmt.Printf("Current cross-shard transaction count: %d (%.1f%%)\n",
		crossShardCount,
		float64(crossShardCount)*100.0/float64(len(transactionHistory)))
	
	// Find accounts involved in cross-shard transactions
	type AccountMove struct {
		accountID   int
		fromCluster int
		toCluster   int
		benefit     int // Number of cross-shard txns eliminated
	}
	
	var suggestedMoves []AccountMove
	
	// Analyze each account involved in cross-shard transactions
	accountInteractions := make(map[int]map[int]int) // account -> cluster -> interaction count
	
	for pair, count := range edgeCount {
		cluster1 := getClusterForAccount(pair.account1)
		cluster2 := getClusterForAccount(pair.account2)
		
		if cluster1 != cluster2 {
			// Track interactions with other clusters
			if accountInteractions[pair.account1] == nil {
				accountInteractions[pair.account1] = make(map[int]int)
			}
			accountInteractions[pair.account1][cluster2] += count
			
			if accountInteractions[pair.account2] == nil {
				accountInteractions[pair.account2] = make(map[int]int)
			}
			accountInteractions[pair.account2][cluster1] += count
		}
	}
	
	// Suggest moves for accounts with strong affinity to other clusters
	for accountID, clusterCounts := range accountInteractions {
		currentCluster := getClusterForAccount(accountID)
		
		// Find best cluster based on interaction frequency
		maxInteractions := 0
		bestCluster := currentCluster
		
		for cluster, count := range clusterCounts {
			if count > maxInteractions {
				maxInteractions = count
				bestCluster = cluster
			}
		}
		
		// Only suggest move if there's significant benefit
		if bestCluster != currentCluster && maxInteractions > 1 {
			suggestedMoves = append(suggestedMoves, AccountMove{
				accountID:   accountID,
				fromCluster: currentCluster,
				toCluster:   bestCluster,
				benefit:     maxInteractions,
			})
		}
	}
	
	// Sort moves by benefit (highest first)
	for i := 0; i < len(suggestedMoves); i++ {
		for j := i + 1; j < len(suggestedMoves); j++ {
			if suggestedMoves[j].benefit > suggestedMoves[i].benefit {
				suggestedMoves[i], suggestedMoves[j] = suggestedMoves[j], suggestedMoves[i]
			}
		}
	}
	
	// Display and apply resharding suggestions
	if len(suggestedMoves) == 0 {
		fmt.Println("\n✓ Current sharding is optimal - no resharding needed.")
	} else {
		fmt.Printf("\n=== Suggested Data Migrations ===\n")
		fmt.Printf("%-15s %-20s %-10s\n", "Account ID", "Migration", "Benefit")
		fmt.Println(strings.Repeat("-", 80))
		
		shardMappingMu.Lock()
		for _, move := range suggestedMoves {
			fmt.Printf("(%d, c%d, c%d)   %d → %d   %d cross-shard txns eliminated\n",
				move.accountID,
				move.fromCluster,
				move.toCluster,
				move.fromCluster,
				move.toCluster,
				move.benefit)
			
			// Apply the move to global shard mapping
			shardMapping[move.accountID] = move.toCluster
		}
		shardMappingMu.Unlock()
		
		// Calculate new cross-shard count
		newCrossShardCount := 0
		for pair, count := range edgeCount {
			cluster1 := getClusterForAccount(pair.account1)
			cluster2 := getClusterForAccount(pair.account2)
			if cluster1 != cluster2 {
				newCrossShardCount += count
			}
		}
		
		improvement := crossShardCount - newCrossShardCount
		fmt.Printf("\n=== Resharding Summary ===\n")
		fmt.Printf("Accounts moved: %d\n", len(suggestedMoves))
		fmt.Printf("Cross-shard transactions: %d → %d (reduced by %d)\n",
			crossShardCount, newCrossShardCount, improvement)
		fmt.Printf("Improvement: %.1f%%\n",
			float64(improvement)*100.0/float64(crossShardCount))
		fmt.Println("\n✓ Resharding complete. New mapping will be used for subsequent test sets.")
	}
	
	fmt.Println(strings.Repeat("=", 80))
}

// Helper functions for min/max
func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func getLogs(serverAddresses map[int]string) {
	fmt.Println("\n" + strings.Repeat("=", 50))
	fmt.Println("GETTING TRANSACTION LOGS FROM ALL SERVERS")
	fmt.Println(strings.Repeat("=", 50))

	// Query servers sequentially to avoid output interleaving
	for nodeID := 1; nodeID <= len(serverAddresses); nodeID++ {
		address, exists := serverAddresses[nodeID]
		if !exists {
			continue
		}

		conn, err := grpc.Dial(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			fmt.Printf(" FAILED to connect to server %d at %s: %v\n", nodeID, address, err)
			continue
		}

		client := pb.NewPaxosNodeClient(conn)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)

		req := &pb.LogRequest{}
		res, err := client.GetLogs(ctx, req)

		cancel()
		conn.Close()

		if err != nil {
			fmt.Printf(" ERROR getting logs from server %d: %v\n", nodeID, err)
			continue
		}

		fmt.Printf("\n === Server %d Logs ===\n", nodeID)

		// Status indicators
		leaderIcon := "👑"
		if !res.IsLeader {
			leaderIcon = "  "
		}
		activeIcon := "🟢"
		if !res.IsActive {
			activeIcon = "🔴"
		}

		fmt.Printf("   %s Node ID: %d, Leader: %t, Active: %t %s\n",
			leaderIcon, res.NodeId, res.IsLeader, res.IsActive, activeIcon)
		fmt.Printf("   Total log entries: %d\n", len(res.Entries))

		if len(res.Entries) == 0 {
			fmt.Println("    No transactions logged yet")
		} else {
			fmt.Println("    Transaction History:")
			for i, entry := range res.Entries {
				// Convert Unix milliseconds to human-readable time
				timestamp := time.UnixMilli(entry.Timestamp)
				timeStr := timestamp.Format("15:04:05.000")
				fmt.Printf("      [%d] Seq:%d, %s, Status:%s, Time:%s\n",
					i+1, entry.SequenceNumber, entry.TransactionInfo, entry.Status, timeStr)
			}
		}
	}
	fmt.Println(strings.Repeat("=", 50))
}

// printView displays NEW-VIEW messages from all nodes
func printView(serverAddresses map[int]string) {
	fmt.Println("\n" + strings.Repeat("=", 60))
	fmt.Println("GETTING NEW-VIEW HISTORY FROM ALL SERVERS")
	fmt.Println(strings.Repeat("=", 60))

	// Query servers sequentially to avoid output interleaving
	for nodeID := 1; nodeID <= len(serverAddresses); nodeID++ {
		address, exists := serverAddresses[nodeID]
		if !exists {
			continue
		}

		conn, err := grpc.Dial(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			fmt.Printf(" FAILED to connect to server %d at %s: %v\n", nodeID, address, err)
			continue
		}

		client := pb.NewPaxosNodeClient(conn)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)

		req := &pb.GetNewViewHistoryRequest{}
		res, err := client.GetNewViewHistory(ctx, req)

		cancel()
		conn.Close()

		if err != nil {
			fmt.Printf(" ERROR getting NEW-VIEW history from server %d: %v\n", nodeID, err)
			continue
		}

		fmt.Printf("\n === Server %d NEW-VIEW History ===\n", nodeID)
		fmt.Printf("   Total NEW-VIEW messages: %d\n", len(res.Entries))

		if len(res.Entries) == 0 {
			fmt.Println("    No NEW-VIEW messages exchanged yet")
		} else {
			for i, nvEntry := range res.Entries {
				fmt.Printf("\n   --- NEW-VIEW #%d ---\n", i+1)
				fmt.Printf("      Leader Node: %d\n", nvEntry.LeaderId)
				fmt.Printf("      Ballot: (%d,%d)\n", nvEntry.Ballot.Number, nvEntry.Ballot.NodeId)

				timestamp := time.UnixMilli(nvEntry.TimestampMs)
				timeStr := timestamp.Format("15:04:05.000")
				fmt.Printf("      Timestamp: %s\n", timeStr)
				fmt.Printf("      AcceptLog entries: %d\n", len(nvEntry.AcceptLog))

				if len(nvEntry.AcceptLog) > 0 {
					fmt.Println("      Transactions:")
					for _, entry := range nvEntry.AcceptLog {
						if entry.AcceptVal.RequestType == "NO-OP" || entry.AcceptVal.ClientId == "NO-OP" {
							fmt.Printf("         Seq %d: NO-OP (ballot: %d,%d)\n",
								entry.AcceptSeq, entry.AcceptNum.Number, entry.AcceptNum.NodeId)
						} else {
							fmt.Printf("         Seq %d: %s → %s, %d units\n",
								entry.AcceptSeq,
								entry.AcceptVal.Transaction.Sender,
								entry.AcceptVal.Transaction.Receiver,
								entry.AcceptVal.Transaction.Amount)
							fmt.Printf("                (ballot: %d,%d, client: %s, ts: %d)\n",
								entry.AcceptNum.Number, entry.AcceptNum.NodeId,
								entry.AcceptVal.ClientId, entry.AcceptVal.Timestamp)
						}
					}
				}
			}
		}
	}
	fmt.Println(strings.Repeat("=", 60))
}

func getStatus(serverAddresses map[int]string, sequenceNumber int) {
	fmt.Println("\n" + strings.Repeat("=", 70))
	fmt.Printf("GETTING STATUS FOR SEQUENCE NUMBER %d FROM ALL NODES\n", sequenceNumber)
	fmt.Println(strings.Repeat("=", 70))

	// Print header
	fmt.Printf("\n%-10s %-10s %-30s %-15s\n", "Node", "Status", "Transaction", "Ballot")
	fmt.Println(strings.Repeat("-", 70))

	// Query servers sequentially to avoid output interleaving
	for nodeID := 1; nodeID <= len(serverAddresses); nodeID++ {
		address, exists := serverAddresses[nodeID]
		if !exists {
			continue
		}

		conn, err := grpc.Dial(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			fmt.Printf("%-10s %-10s %-30s %-15s\n",
				fmt.Sprintf("Node %d", nodeID), "ERROR", "Connection failed", "-")
			continue
		}

		client := pb.NewPaxosNodeClient(conn)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)

		req := &pb.GetStatusRequest{
			SequenceNumber: int32(sequenceNumber),
		}
		res, err := client.GetStatus(ctx, req)

		cancel()
		conn.Close()

		if err != nil {
			fmt.Printf("%-10s %-10s %-30s %-15s\n",
				fmt.Sprintf("Node %d", nodeID), "ERROR", "RPC failed", "-")
			continue
		}

		// Format status with explanation
		var statusLabel string
		switch res.Status {
		case "A":
			statusLabel = "A (Accepted)"
		case "C":
			statusLabel = "C (Committed)"
		case "E":
			statusLabel = "E (Executed)"
		case "X":
			statusLabel = "X (No Status)"
		default:
			statusLabel = res.Status
		}

		// Format transaction info
		txInfo := res.TransactionInfo
		if txInfo == "" {
			txInfo = "-"
		}

		// Format ballot
		ballotStr := "-"
		if res.Ballot != nil {
			ballotStr = fmt.Sprintf("(%d,%d)", res.Ballot.Number, res.Ballot.NodeId)
		}

		fmt.Printf("%-10s %-10s %-30s %-15s\n",
			fmt.Sprintf("Node %d", nodeID),
			statusLabel,
			txInfo,
			ballotStr)
	}

	fmt.Println(strings.Repeat("=", 70))

	// Print status legend
	fmt.Println("\nStatus Legend:")
	fmt.Println("  A = Accepted  (node received valid accept message from leader)")
	fmt.Println("  C = Committed (commit message received, awaiting execution)")
	fmt.Println("  E = Executed  (transaction completed)")
	fmt.Println("  X = No Status (sequence not yet processed)")
}
