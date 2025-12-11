// node_runner.go - Node runner for 9-node 3-cluster system
package main

import (
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"syscall"
)

func main() {
	if len(os.Args) != 2 {
		fmt.Println("Usage: ./server <node_id>")
		fmt.Println("Example: ./server 1")
		fmt.Println("Node IDs: 1-9 (Cluster 1: nodes 1-3, Cluster 2: nodes 4-6, Cluster 3: nodes 7-9)")
		return
	}

	nodeID, err := strconv.Atoi(os.Args[1])
	if err != nil || nodeID < 1 || nodeID > 9 {
		fmt.Printf("Invalid node ID: %s (must be 1-9)\n", os.Args[1])
		return
	}

	// All 9 nodes with their addresses
	allNodes := map[int]string{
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

	// Determine cluster ID based on node ID
	var clusterID int

	if nodeID >= 1 && nodeID <= 3 {
		clusterID = 1
	} else if nodeID >= 4 && nodeID <= 6 {
		clusterID = 2
	} else { // nodeID >= 7 && nodeID <= 9
		clusterID = 3
	}

	fmt.Printf("Starting Paxos Node %d in Cluster %d\n", nodeID, clusterID)

	// Initialize enhanced server with 2PC support
	server, err := InitializeEnhancedServer(nodeID, clusterID, allNodes)
	if err != nil {
		fmt.Printf("Failed to initialize server: %v\n", err)
		return
	}

	// Set cluster leaders: n1 for c1, n4 for c2, n7 for c3
	if nodeID == 1 || nodeID == 4 || nodeID == 7 {
		server.SetLeader(true)
		fmt.Printf("[Node %d] Set as initial leader of cluster %d\n", nodeID, clusterID)
	} else {
		fmt.Printf("[Node %d] Starting as follower\n", nodeID)
	}

	address := allNodes[nodeID]
	err = server.StartServer(address)
	if err != nil {
		fmt.Printf("Failed to start server: %v\n", err)
		return
	}

	fmt.Printf("Node %d running on %s\n", nodeID, address)

	// Wait for interrupt signal
	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt, syscall.SIGTERM)
	<-c

	fmt.Printf("\nNode %d shutting down...\n", nodeID)
	server.Close()
}
