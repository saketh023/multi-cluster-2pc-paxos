// smallbank_benchmark.go - SmallBank benchmark implementation for distributed systems
package main

import (
	"fmt"
	"math"
	"math/rand"
	"sync"
	"time"
)

// SmallBankBenchmark implements the SmallBank workload generator
type SmallBankBenchmark struct {
	numAccounts      int
	readOnlyRatio    float64       // Percentage of read-only transactions (0.0-1.0)
	intrashardRatio  float64       // Percentage of intra-shard transactions (0.0-1.0)
	skewness         float64       // Zipfian skewness (0.0-1.0), higher = more hotkeys
	distribution     string        // "uniform" or "skewed"
	accounts         []string      // Pool of account IDs
	hotkeys          map[string]bool // Frequently accessed accounts
	rand             *rand.Rand
	mu               sync.Mutex
}

// NewSmallBankBenchmark creates a new SmallBank benchmark instance
func NewSmallBankBenchmark(readOnlyRatio, intrashardRatio, skewness float64, distribution string) *SmallBankBenchmark {
	sbb := &SmallBankBenchmark{
		numAccounts:     9000,
		readOnlyRatio:   readOnlyRatio,
		intrashardRatio: intrashardRatio,
		skewness:        skewness,
		distribution:    distribution,
		accounts:        make([]string, 0),
		hotkeys:         make(map[string]bool),
		rand:            rand.New(rand.NewSource(time.Now().UnixNano())),
	}

	// Initialize account IDs (1-9000)
	for i := 1; i <= sbb.numAccounts; i++ {
		sbb.accounts = append(sbb.accounts, fmt.Sprintf("%d", i))
	}

	// Identify hotkeys based on skewness
	if distribution == "skewed" && skewness > 0 {
		sbb.identifyHotkeys()
	}

	fmt.Printf("[Benchmark] SmallBank initialized: %d accounts, readonly=%.1f%%, intrashard=%.1f%%, skew=%.2f, dist=%s\n",
		sbb.numAccounts, readOnlyRatio*100, intrashardRatio*100, skewness, distribution)
	return sbb
}

// identifyHotkeys marks a small set of accounts as frequently accessed
func (sbb *SmallBankBenchmark) identifyHotkeys() {
	hotspotSize := int(math.Max(1, float64(sbb.numAccounts)*0.1*sbb.skewness)) // 10% of accounts at max skew
	fmt.Printf("[Benchmark] Creating %d hotkeys with skewness %.2f\n", hotspotSize, sbb.skewness)

	sbb.mu.Lock()
	defer sbb.mu.Unlock()

	for i := 0; i < hotspotSize && i < len(sbb.accounts); i++ {
		sbb.hotkeys[sbb.accounts[i]] = true
	}
}

// selectAccount picks an account based on distribution (uniform or Zipfian skewed)
func (sbb *SmallBankBenchmark) selectAccount() string {
	sbb.mu.Lock()
	defer sbb.mu.Unlock()

	if sbb.distribution == "skewed" && sbb.skewness > 0 && len(sbb.hotkeys) > 0 {
		// Zipfian-like: 80% of accesses to 20% of hotkeys
		if sbb.rand.Float64() < 0.8*sbb.skewness {
			// Pick random hotkey
			i := sbb.rand.Intn(len(sbb.accounts) / 10)
			return sbb.accounts[i]
		}
	}

	// Uniform distribution or non-skewed access
	return sbb.accounts[sbb.rand.Intn(len(sbb.accounts))]
}

// selectAccountInShard picks an account within a specific shard range
func (sbb *SmallBankBenchmark) selectAccountInShard(shard int) string {
	sbb.mu.Lock()
	defer sbb.mu.Unlock()

	var minID, maxID int
	switch shard {
	case 1:
		minID, maxID = 1, 3000
	case 2:
		minID, maxID = 3001, 6000
	case 3:
		minID, maxID = 6001, 9000
	default:
		minID, maxID = 1, 9000
	}

	accountNum := minID + sbb.rand.Intn(maxID-minID+1)
	return fmt.Sprintf("%d", accountNum)
}

// GenerateTransaction generates a single SmallBank transaction
func (sbb *SmallBankBenchmark) GenerateTransaction() string {
	sbb.mu.Lock()
	isReadOnly := sbb.rand.Float64() < sbb.readOnlyRatio
	isIntrashard := sbb.rand.Float64() < sbb.intrashardRatio
	sbb.mu.Unlock()

	if isReadOnly {
		// Balance query (read-only)
		sender := sbb.selectAccount()
		return fmt.Sprintf("%s", sender)
	}

	// Transfer transaction (read-write)
	if isIntrashard {
		// Both sender and receiver in same shard
		shard := sbb.selectShard()
		sender := sbb.selectAccountInShard(shard)
		receiver := sbb.selectAccountInShard(shard)

		// Ensure different accounts
		for receiver == sender {
			receiver = sbb.selectAccountInShard(shard)
		}

		amount := sbb.selectAmount()
		return fmt.Sprintf("%s,%s,%d", sender, receiver, amount)
	}

	// Cross-shard transfer
	senderShard := sbb.selectShard()
	receiverShard := sbb.selectShard()

	// Ensure different shards
	for receiverShard == senderShard {
		receiverShard = sbb.selectShard()
	}

	sender := sbb.selectAccountInShard(senderShard)
	receiver := sbb.selectAccountInShard(receiverShard)

	amount := sbb.selectAmount()
	return fmt.Sprintf("%s,%s,%d", sender, receiver, amount)
}

// selectShard picks a random cluster shard (1-3)
func (sbb *SmallBankBenchmark) selectShard() int {
	sbb.mu.Lock()
	defer sbb.mu.Unlock()
	return sbb.rand.Intn(3) + 1
}

// selectAmount generates a random transfer amount (1-10)
func (sbb *SmallBankBenchmark) selectAmount() int {
	sbb.mu.Lock()
	defer sbb.mu.Unlock()
	return sbb.rand.Intn(10) + 1
}

// GenerateWorkload generates a complete workload of N transactions
func (sbb *SmallBankBenchmark) GenerateWorkload(numTransactions int) []string {
	fmt.Printf("[Benchmark] Generating %d transactions...\n", numTransactions)
	workload := make([]string, numTransactions)

	for i := 0; i < numTransactions; i++ {
		workload[i] = sbb.GenerateTransaction()
	}

	fmt.Printf("[Benchmark] Workload generation complete\n")
	return workload
}

// GetStatistics returns benchmark configuration statistics
func (sbb *SmallBankBenchmark) GetStatistics() map[string]interface{} {
	stats := map[string]interface{}{
		"total_accounts":      sbb.numAccounts,
		"read_only_ratio":     fmt.Sprintf("%.1f%%", sbb.readOnlyRatio*100),
		"intrashard_ratio":    fmt.Sprintf("%.1f%%", sbb.intrashardRatio*100),
		"crossshard_ratio":    fmt.Sprintf("%.1f%%", (1.0-sbb.intrashardRatio)*100),
		"skewness_parameter":  sbb.skewness,
		"distribution":        sbb.distribution,
		"num_hotkeys":         len(sbb.hotkeys),
	}
	return stats
}
