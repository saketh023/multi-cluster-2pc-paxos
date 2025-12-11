// database.go - SQLite database management for persistent storage
package main

import (
	"database/sql"
	"fmt"
	"os"
	"sync"

	_ "modernc.org/sqlite"
)

// Database manages SQLite connection and operations
type Database struct {
	conn   *sql.DB
	nodeID int
	mu     sync.RWMutex
}

// NewDatabase initializes and returns a new database instance
func NewDatabase(nodeID int) (*Database, error) {
	// Create db directory if it doesn't exist
	os.MkdirAll("db", 0755)
	dbPath := fmt.Sprintf("db/node_%d.db", nodeID)
	conn, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, fmt.Errorf("failed to open database: %v", err)
	}

	db := &Database{
		conn:   conn,
		nodeID: nodeID,
	}

	// Initialize schema if not exists
	err = db.initializeSchema()
	if err != nil {
		return nil, err
	}

	// Initialize test accounts with 10 units each
	err = db.initializeTestAccounts()
	if err != nil {
		return nil, err
	}

	fmt.Printf("[DB] Database initialized for node %d at %s\n", nodeID, dbPath)
	return db, nil
}

// initializeSchema creates necessary tables if they don't exist
func (db *Database) initializeSchema() error {
	schema := `
	CREATE TABLE IF NOT EXISTS accounts (
		account_id TEXT PRIMARY KEY,
		balance INTEGER NOT NULL DEFAULT 10,
		created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
		last_updated DATETIME DEFAULT CURRENT_TIMESTAMP
	);

	CREATE TABLE IF NOT EXISTS transactions (
		transaction_id TEXT PRIMARY KEY,
		sender TEXT NOT NULL,
		receiver TEXT NOT NULL,
		amount INTEGER NOT NULL,
		status TEXT NOT NULL,
		timestamp INTEGER NOT NULL,
		created_at DATETIME DEFAULT CURRENT_TIMESTAMP
	);

	CREATE TABLE IF NOT EXISTS two_phase_commits (
		transaction_id TEXT PRIMARY KEY,
		sender TEXT NOT NULL,
		receiver TEXT NOT NULL,
		amount INTEGER NOT NULL,
		phase TEXT NOT NULL,
		status TEXT NOT NULL,
		coordinator_id INTEGER,
		prepared_at DATETIME,
		committed_at DATETIME,
		created_at DATETIME DEFAULT CURRENT_TIMESTAMP
	);

	CREATE TABLE IF NOT EXISTS write_ahead_log (
		log_id INTEGER PRIMARY KEY AUTOINCREMENT,
		transaction_id TEXT NOT NULL,
		item_id TEXT NOT NULL,
		old_value INTEGER,
		new_value INTEGER,
		phase TEXT,
		created_at DATETIME DEFAULT CURRENT_TIMESTAMP
	);

	CREATE TABLE IF NOT EXISTS resharding_events (
		event_id INTEGER PRIMARY KEY AUTOINCREMENT,
		item_id TEXT NOT NULL,
		source_cluster INTEGER,
		destination_cluster INTEGER,
		timestamp INTEGER,
		created_at DATETIME DEFAULT CURRENT_TIMESTAMP
	);
	`

	_, err := db.conn.Exec(schema)
	return err
}

// initializeTestAccounts creates test accounts if they don't exist
// clusterID determines which range of accounts to initialize:
// Cluster 1: 1-3000, Cluster 2: 3001-6000, Cluster 3: 6001-9000
func (db *Database) initializeTestAccounts() error {
	// Determine cluster ID from node ID
	nodeID := db.nodeID
	var clusterID int
	var startID, endID int

	// Calculate cluster ID from node ID
	if nodeID >= 1 && nodeID <= 3 {
		clusterID = 1
		startID = 1
		endID = 3000
	} else if nodeID >= 4 && nodeID <= 6 {
		clusterID = 2
		startID = 3001
		endID = 6000
	} else if nodeID >= 7 && nodeID <= 9 {
		clusterID = 3
		startID = 6001
		endID = 9000
	} else {
		// Fallback for invalid node IDs
		return fmt.Errorf("invalid node ID: %d, must be 1-9", nodeID)
	}

	// Use batch insert for efficiency
	tx, err := db.conn.Begin()
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %v", err)
	}
	defer tx.Rollback()

	stmt, err := tx.Prepare("INSERT OR IGNORE INTO accounts (account_id, balance) VALUES (?, ?)")
	if err != nil {
		return fmt.Errorf("failed to prepare statement: %v", err)
	}
	defer stmt.Close()

	// Insert accounts for this cluster's shard only
	for i := startID; i <= endID; i++ {
		_, err := stmt.Exec(fmt.Sprintf("%d", i), 10)
		if err != nil {
			return fmt.Errorf("failed to initialize account %d: %v", i, err)
		}
	}

	err = tx.Commit()
	if err != nil {
		return fmt.Errorf("failed to commit transaction: %v", err)
	}

	fmt.Printf("[DB] Cluster %d (Node %d) initialized with accounts %d-%d (3000 accounts)\n", clusterID, nodeID, startID, endID)
	return nil
}

// GetBalance retrieves the current balance for an account
func (db *Database) GetBalance(accountID string) (int, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	var balance int
	err := db.conn.QueryRow("SELECT balance FROM accounts WHERE account_id = ?", accountID).Scan(&balance)
	if err != nil {
		return 0, fmt.Errorf("account not found: %s", accountID)
	}
	return balance, nil
}

// UpdateBalance updates the balance for an account
func (db *Database) UpdateBalance(accountID string, newBalance int) error {
	db.mu.Lock()
	defer db.mu.Unlock()

	_, err := db.conn.Exec("UPDATE accounts SET balance = ?, last_updated = CURRENT_TIMESTAMP WHERE account_id = ?", newBalance, accountID)
	return err
}

// GetAllBalances retrieves all account balances
func (db *Database) GetAllBalances() (map[string]int, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	balances := make(map[string]int)
	rows, err := db.conn.Query("SELECT account_id, balance FROM accounts ORDER BY account_id")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		var accountID string
		var balance int
		if err := rows.Scan(&accountID, &balance); err != nil {
			return nil, err
		}
		balances[accountID] = balance
	}

	return balances, nil
}

// LogTransaction records a transaction in the database
func (db *Database) LogTransaction(txID, sender, receiver string, amount int, status string, timestamp int64) error {
	db.mu.Lock()
	defer db.mu.Unlock()

	_, err := db.conn.Exec(
		"INSERT INTO transactions (transaction_id, sender, receiver, amount, status, timestamp) VALUES (?, ?, ?, ?, ?, ?)",
		txID, sender, receiver, amount, status, timestamp,
	)
	return err
}

// LogTwoPhaseCommit records a 2PC transaction event in the database
func (db *Database) LogTwoPhaseCommit(txID, sender, receiver string, amount int, phase, status string, coordinatorID int) error {
	db.mu.Lock()
	defer db.mu.Unlock()

	_, err := db.conn.Exec(
		"INSERT OR REPLACE INTO two_phase_commits (transaction_id, sender, receiver, amount, phase, status, coordinator_id) VALUES (?, ?, ?, ?, ?, ?, ?)",
		txID, sender, receiver, amount, phase, status, coordinatorID,
	)
	return err
}

// AddWALEntry records a write-ahead log entry for undo operations
func (db *Database) AddWALEntry(txID, itemID string, oldVal, newVal int, phase string) error {
	db.mu.Lock()
	defer db.mu.Unlock()

	_, err := db.conn.Exec(
		"INSERT INTO write_ahead_log (transaction_id, item_id, old_value, new_value, phase) VALUES (?, ?, ?, ?, ?)",
		txID, itemID, oldVal, newVal, phase,
	)
	return err
}

// GetWALEntries retrieves all WAL entries for a specific transaction
func (db *Database) GetWALEntries(txID string) ([]map[string]interface{}, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	var entries []map[string]interface{}
	rows, err := db.conn.Query("SELECT transaction_id, item_id, old_value, new_value, phase FROM write_ahead_log WHERE transaction_id = ? ORDER BY log_id", txID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		var txID, itemID, phase string
		var oldVal, newVal int
		if err := rows.Scan(&txID, &itemID, &oldVal, &newVal, &phase); err != nil {
			return nil, err
		}
		entry := map[string]interface{}{
			"transaction_id": txID,
			"item_id":        itemID,
			"old_value":      oldVal,
			"new_value":      newVal,
			"phase":          phase,
		}
		entries = append(entries, entry)
	}

	return entries, nil
}

// DeleteWALEntries removes WAL entries after successful commit
func (db *Database) DeleteWALEntries(txID string) error {
	db.mu.Lock()
	defer db.mu.Unlock()

	_, err := db.conn.Exec("DELETE FROM write_ahead_log WHERE transaction_id = ?", txID)
	return err
}

// LogReshardingEvent records a data item movement during resharding
func (db *Database) LogReshardingEvent(itemID string, sourceCluster, destCluster int, timestamp int64) error {
	db.mu.Lock()
	defer db.mu.Unlock()

	_, err := db.conn.Exec(
		"INSERT INTO resharding_events (item_id, source_cluster, destination_cluster, timestamp) VALUES (?, ?, ?, ?)",
		itemID, sourceCluster, destCluster, timestamp,
	)
	return err
}

// GetReshardingEvents retrieves all recorded resharding events
func (db *Database) GetReshardingEvents() ([]map[string]interface{}, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	var events []map[string]interface{}
	rows, err := db.conn.Query("SELECT item_id, source_cluster, destination_cluster FROM resharding_events ORDER BY event_id")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		var itemID string
		var sourceCluster, destCluster int
		if err := rows.Scan(&itemID, &sourceCluster, &destCluster); err != nil {
			return nil, err
		}
		event := map[string]interface{}{
			"item_id":             itemID,
			"source_cluster":      sourceCluster,
			"destination_cluster": destCluster,
		}
		events = append(events, event)
	}

	return events, nil
}

// ClearDatabase drops all tables and reinitializes schema
func (db *Database) ClearDatabase() error {
	db.mu.Lock()
	defer db.mu.Unlock()

	dropSchema := `
	DROP TABLE IF EXISTS accounts;
	DROP TABLE IF EXISTS transactions;
	DROP TABLE IF EXISTS two_phase_commits;
	DROP TABLE IF EXISTS write_ahead_log;
	DROP TABLE IF EXISTS resharding_events;
	`

	_, err := db.conn.Exec(dropSchema)
	if err != nil {
		return err
	}

	return nil
}

// Close closes the database connection gracefully
func (db *Database) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.conn.Close()
}
