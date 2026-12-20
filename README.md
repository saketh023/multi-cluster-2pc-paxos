# Multi-Cluster 2PC & Multi-Paxos Distributed Transaction Engine

A scalable, fault-tolerant distributed transaction processing system built from scratch in **Go** and **gRPC**. The system partitions 9,000 accounts across 3 replicated clusters (9 nodes total), combining **Multi-Paxos** for intra-shard state machine replication with **Two-Phase Commit (2PC)** for cross-shard atomicity, WAL-based rollback, and centralized hypergraph resharding.

## Architecture

- **Topology:** 9 independent nodes (`n1`–`n9`) organized into 3 clusters (`C1`, `C2`, `C3`), each replicating a single data shard under a fail-stop model.
- **Initial Sharding:** Range-partitioned key-value store (`C1: 1–3000`, `C2: 3001–6000`, `C3: 6001–9000`), with each account initialized to 10 units.
- **Communication:** Inter-node and client-to-node RPCs defined via Protocol Buffers (`proto/paxos.proto`) over gRPC with no shared memory.

### Transaction Flows
1. **Read-Only (`(s)`):** Served directly by the shard leader without running consensus, with client-side timeout and retry handling.
2. **Intra-Shard (`(s, r, amt)`):** The shard leader checks and acquires locks on `s` and `r`, replicates the transaction via Multi-Paxos, executes the transfer, and releases locks.
3. **Cross-Shard (`(s, r, amt)`):** The sender's cluster acts as the **2PC Coordinator** and the receiver's cluster acts as the **2PC Participant**:
   - **Prepare Phase (`P`):** Both clusters acquire account locks, replicate a `P`-tagged Multi-Paxos entry, execute tentative updates, and record undo entries in a Write-Ahead Log (WAL).
   - **Commit / Abort Phase (`C` / `A`):** Upon receiving `PREPARED` from the participant, the coordinator replicates `C` under the same sequence number, broadcasts `COMMIT`, and releases locks. On lock conflict or timeout, both shards replicate `A`, roll back tentative state via the WAL, and release locks.

### Resharding & Benchmarking
- **Hypergraph Resharding (`resharding.go`):** Analyzes recent transaction history by modeling accounts as vertices and transactions as hyperedges, computing a balanced partition that minimizes cross-shard transfers (`PrintReshard`).
- **SmallBank Benchmark (`smallbank_benchmark.go`):** Evaluates client-observed throughput and latency across configurable read/write ratios, cross-shard percentages, and uniform vs. skewed (hotspot) access distributions.

## Repository Structure

```text
.
├── proto/
│   └── paxos.proto                # gRPC service & message definitions
├── server.go                      # Multi-Paxos consensus & node state machine
├── server_2pc.go                  # Two-Phase Commit coordinator & participant logic
├── server_integration.go          # Cluster integration, RPC handlers, & lifecycle
├── database.go                    # Embedded key-value persistence & WAL
├── resharding.go                  # Centralized hypergraph shard redistribution
├── client.go                      # Transaction driver, failure injection, & CLI
├── node_runner.go                 # Standalone node launcher
├── smallbank_benchmark.go         # Configurable SmallBank workload generator
├── start_servers.bat              # Windows script to launch all 9 nodes
├── stop_servers.bat               # Windows script to tear down all 9 nodes
├── test_cross_shard.csv           # Cross-shard 2PC test cases
├── test_2pc_replication.csv       # 2PC + Multi-Paxos replication test cases
├── ts10.csv                       # Extended multi-set test suite
└── CSE535-F25-Project-3-Testcases.csv
