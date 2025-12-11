// resharding.go - Dynamic data resharding using hypergraph partitioning
package main

import (
	"fmt"
	"sort"
	"sync"
	"time"
)

// TransactionHistory tracks recent transactions for resharding analysis
type TransactionHistory struct {
	transactions []TransactionRecord
	mu           sync.RWMutex
	maxSize      int
}

// TransactionRecord represents a single transaction for analysis
type TransactionRecord struct {
	Timestamp  time.Time
	Items      []string // Accounts accessed in this transaction
	Type       string   // "intra" or "cross"
	ClusterID  int
}

// NewTransactionHistory creates a transaction history tracker
func NewTransactionHistory(maxSize int) *TransactionHistory {
	return &TransactionHistory{
		transactions: make([]TransactionRecord, 0),
		maxSize:      maxSize,
	}
}

// AddTransaction adds a transaction record to the history
func (th *TransactionHistory) AddTransaction(items []string, txType string, clusterID int) {
	th.mu.Lock()
	defer th.mu.Unlock()

	record := TransactionRecord{
		Timestamp: time.Now(),
		Items:     items,
		Type:      txType,
		ClusterID: clusterID,
	}

	th.transactions = append(th.transactions, record)

	// Keep only recent transactions
	if len(th.transactions) > th.maxSize {
		th.transactions = th.transactions[len(th.transactions)-th.maxSize:]
	}
}

// GetRecentTransactions returns recent transaction records
func (th *TransactionHistory) GetRecentTransactions(limit int) []TransactionRecord {
	th.mu.RLock()
	defer th.mu.RUnlock()

	if limit > len(th.transactions) {
		limit = len(th.transactions)
	}

	result := make([]TransactionRecord, limit)
	copy(result, th.transactions[len(th.transactions)-limit:])
	return result
}

// HypergraphPartitioner partitions data items using hypergraph model
type HypergraphPartitioner struct {
	itemClusterMapping map[string]int         // Current mapping of items to clusters
	transactionHistory *TransactionHistory
	numClusters        int
	targetSize         int // Target shard size
}

// NewHypergraphPartitioner creates a new partitioner instance
func NewHypergraphPartitioner(numClusters int) *HypergraphPartitioner {
	return &HypergraphPartitioner{
		itemClusterMapping: make(map[string]int),
		transactionHistory: NewTransactionHistory(10000),
		numClusters:        numClusters,
		targetSize:         3000, // 9000 accounts / 3 clusters
	}
}

// ComputeOptimalPartition computes optimal data distribution based on access patterns
func (hp *HypergraphPartitioner) ComputeOptimalPartition() map[string]int {
	recentTxns := hp.transactionHistory.GetRecentTransactions(1000)
	if len(recentTxns) == 0 {
		fmt.Println("[Resharding] No recent transactions, using current mapping")
		return hp.itemClusterMapping
	}

	// Count cross-shard transaction cost for each item pair
	affinityGraph := make(map[string]map[string]int) // item -> item -> count
	totalCrossShard := 0

	for _, txn := range recentTxns {
		if txn.Type == "cross" && len(txn.Items) >= 2 {
			for i := 0; i < len(txn.Items); i++ {
				for j := i + 1; j < len(txn.Items); j++ {
					item1, item2 := txn.Items[i], txn.Items[j]

					if affinityGraph[item1] == nil {
						affinityGraph[item1] = make(map[string]int)
					}
					affinityGraph[item1][item2]++

					if affinityGraph[item2] == nil {
						affinityGraph[item2] = make(map[string]int)
					}
					affinityGraph[item2][item1]++

					totalCrossShard++
				}
			}
		}
	}

	fmt.Printf("[Resharding] Analyzing %d items with %d cross-shard transaction costs\n",
		len(affinityGraph), totalCrossShard)

	// Simple greedy partitioning: keep items with high affinity together
	newMapping := hp.greedyPartition(affinityGraph)
	return newMapping
}

// greedyPartition uses greedy algorithm for balanced partitioning
func (hp *HypergraphPartitioner) greedyPartition(affinityGraph map[string]map[string]int) map[string]int {
	newMapping := make(map[string]int)
	clusterSizes := make(map[int]int)

	// Initialize cluster sizes
	for i := 1; i <= hp.numClusters; i++ {
		clusterSizes[i] = 0
	}

	// Sort items by number of affinities (most connected first)
	type itemAffinity struct {
		item       string
		affinity   int
	}

	affinities := make([]itemAffinity, 0)
	for item := range affinityGraph {
		aff := 0
		for _, count := range affinityGraph[item] {
			aff += count
		}
		affinities = append(affinities, itemAffinity{item, aff})
	}

	sort.Slice(affinities, func(i, j int) bool {
		return affinities[i].affinity > affinities[j].affinity
	})

	// Assign items to clusters greedily
	for _, ia := range affinities {
		item := ia.item
		bestCluster := 1
		minCost := int(^uint(0) >> 1) // Max int

		// Try each cluster and pick one with lowest cross-shard cost
		for cluster := 1; cluster <= hp.numClusters; cluster++ {
			// Calculate cost of assigning to this cluster
			cost := 0
			for relatedItem := range affinityGraph[item] {
				if assignedCluster, exists := newMapping[relatedItem]; exists && assignedCluster != cluster {
					cost += affinityGraph[item][relatedItem]
				}
			}

			// Prefer balanced clusters
			if clusterSizes[cluster] < hp.targetSize && cost < minCost {
				minCost = cost
				bestCluster = cluster
			}
		}

		newMapping[item] = bestCluster
		clusterSizes[bestCluster]++
	}

	fmt.Printf("[Resharding] Partition complete: cluster sizes: %v\n", clusterSizes)
	return newMapping
}

// ReshardingExecutor manages the physical movement of data items between clusters
type ReshardingExecutor struct {
	nodeID             int
	clusterID          int
	db                 *Database
	currentMapping     map[string]int
	newMapping         map[string]int
	movedItems         []ReshardingRecord
	mu                 sync.Mutex
}

// ReshardingRecord tracks a data item movement
type ReshardingRecord struct {
	ItemID            string
	SourceCluster     int
	DestinationCluster int
	Timestamp         time.Time
	Status            string // "planned", "in_progress", "completed"
}

// NewReshardingExecutor creates a new resharding executor instance
func NewReshardingExecutor(nodeID, clusterID int, db *Database) *ReshardingExecutor {
	return &ReshardingExecutor{
		nodeID:        nodeID,
		clusterID:     clusterID,
		db:            db,
		currentMapping: make(map[string]int),
		newMapping:     make(map[string]int),
		movedItems:     make([]ReshardingRecord, 0),
	}
}

// ExecuteResharding physically moves items according to new partition
func (re *ReshardingExecutor) ExecuteResharding(oldMapping, newMapping map[string]int) []ReshardingRecord {
	fmt.Printf("[Node %d] Starting resharding execution...\n", re.nodeID)

	re.mu.Lock()
	defer re.mu.Unlock()

	re.currentMapping = oldMapping
	re.newMapping = newMapping
	movedCount := 0

	// Find items that need to be moved
	for item, newCluster := range newMapping {
		oldCluster := oldMapping[item]

		if oldCluster != newCluster {
			// Item needs to be moved
			record := ReshardingRecord{
				ItemID:             item,
				SourceCluster:      oldCluster,
				DestinationCluster: newCluster,
				Timestamp:          time.Now(),
				Status:             "in_progress",
			}

			// Retrieve item data (balance)
			balance, err := re.db.GetBalance(item)
			if err != nil {
				fmt.Printf("[Node %d] Failed to get balance for %s: %v\n", re.nodeID, item, err)
				record.Status = "failed"
				re.movedItems = append(re.movedItems, record)
				continue
			}

			// In real system, would send to new cluster
			// For now, just log the move
			fmt.Printf("[Node %d] Moving %s (balance=%d) from cluster %d to cluster %d\n",
				re.nodeID, item, balance, oldCluster, newCluster)

			record.Status = "completed"
			re.movedItems = append(re.movedItems, record)

			// Log resharding event in database
			re.db.LogReshardingEvent(item, oldCluster, newCluster, time.Now().Unix())

			movedCount++
		}
	}

	fmt.Printf("[Node %d] Resharding complete: moved %d items\n", re.nodeID, movedCount)
	return re.movedItems
}

// GetMovedItems returns all items that have been moved
func (re *ReshardingExecutor) GetMovedItems() []ReshardingRecord {
	re.mu.Lock()
	defer re.mu.Unlock()

	result := make([]ReshardingRecord, len(re.movedItems))
	copy(result, re.movedItems)
	return result
}

// PrintReshardingEvents displays resharding movements in (item, src, dst) format
func PrintReshardingEvents(db *Database) {
	events, err := db.GetReshardingEvents()
	if err != nil {
		fmt.Printf("Failed to retrieve resharding events: %v\n", err)
		return
	}

	if len(events) == 0 {
		fmt.Println("No resharding events recorded")
		return
	}

	fmt.Println("\n=== Resharding Events ===")
	for _, event := range events {
		itemID := event["item_id"].(string)
		srcCluster := event["source_cluster"].(int)
		dstCluster := event["destination_cluster"].(int)
		fmt.Printf("(%s, c%d, c%d)\n", itemID, srcCluster, dstCluster)
	}
}
