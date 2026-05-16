package metadata

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"strings"
	"time"
)

// ErrTableAlreadyExists is returned when creating a duplicate table.
var ErrTableAlreadyExists = errors.New("table already exists")

// ColumnDef describes a single table column.
type ColumnDef struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

// TableDefinition is the schema + sharding config for a distributed table.
type TableDefinition struct {
	TableName  string      `json:"table_name"`
	Columns    []ColumnDef `json:"columns"`
	PrimaryKey string      `json:"primary_key"`
	ShardCount int         `json:"shard_count"`
	CreatedAt  time.Time   `json:"created_at"`
}

// ShardMapping maps a single shard to its primary and replica node.
type ShardMapping struct {
	TableName string `json:"table_name"`
	ShardID   int    `json:"shard_id"`
	NodeID    string `json:"node_id"`
	ReplicaID string `json:"replica_id"`
}

// NodeInfo represents a node in the cluster.
type NodeInfo struct {
	NodeID      string    `json:"node_id"`
	URL         string    `json:"url"`
	Role        string    `json:"role"`
	Status      string    `json:"status"`
	LastChecked time.Time `json:"last_checked"`
}

// Manager manages all metadata stored in MySQL.
type Manager struct {
	db *sql.DB
}

// NewManager constructs a Manager backed by the given DB.
func NewManager(db *sql.DB) *Manager { return &Manager{db: db} }

// InitSchema creates all required metadata tables if they do not exist.
func (m *Manager) InitSchema() error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS nodes (
			node_id      VARCHAR(64)  PRIMARY KEY,
			url          VARCHAR(255) NOT NULL,
			role         VARCHAR(32)  NOT NULL DEFAULT 'slave',
			status       VARCHAR(32)  NOT NULL DEFAULT 'unknown',
			last_checked DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP
		) ENGINE=InnoDB`,

		`CREATE TABLE IF NOT EXISTS table_definitions (
			table_name  VARCHAR(128) PRIMARY KEY,
			columns_json TEXT        NOT NULL,
			primary_key VARCHAR(64)  NOT NULL,
			shard_count INT          NOT NULL DEFAULT 3,
			created_at  DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP
		) ENGINE=InnoDB`,

		`CREATE TABLE IF NOT EXISTS shard_mappings (
			id         INT AUTO_INCREMENT PRIMARY KEY,
			table_name VARCHAR(128) NOT NULL,
			shard_id   INT          NOT NULL,
			node_id    VARCHAR(64)  NOT NULL,
			replica_id VARCHAR(64)  NOT NULL DEFAULT '',
			UNIQUE KEY uk_table_shard (table_name, shard_id)
		) ENGINE=InnoDB`,

		`CREATE TABLE IF NOT EXISTS replication_log (
			id         BIGINT AUTO_INCREMENT PRIMARY KEY,
			event_type VARCHAR(64)  NOT NULL,
			table_name VARCHAR(128) NOT NULL DEFAULT '',
			node_id    VARCHAR(64)  NOT NULL DEFAULT '',
			detail     TEXT,
			created_at DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP
		) ENGINE=InnoDB`,

		`CREATE TABLE IF NOT EXISTS replication_queue (
			id         BIGINT AUTO_INCREMENT PRIMARY KEY,
			node_id    VARCHAR(64)  NOT NULL,
			sql_query  TEXT         NOT NULL,
			args_json  TEXT         NOT NULL,
			created_at DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP
		) ENGINE=InnoDB`,
	}
	for _, s := range stmts {
		if _, err := m.db.Exec(s); err != nil {
			return fmt.Errorf("init schema: %w", err)
		}
	}
	return nil
}

// RegisterNode upserts a node record.
func (m *Manager) RegisterNode(n NodeInfo) error {
	_, err := m.db.Exec(
		`INSERT INTO nodes (node_id,url,role,status,last_checked) VALUES(?,?,?,?,NOW())
		 ON DUPLICATE KEY UPDATE url=VALUES(url),role=VALUES(role),status=VALUES(status),last_checked=NOW()`,
		n.NodeID, n.URL, n.Role, n.Status,
	)
	return err
}

// UpdateNodeHealth updates a node's status and last_checked timestamp.
func (m *Manager) UpdateNodeHealth(nodeID, status string) error {
	_, err := m.db.Exec(`UPDATE nodes SET status=?,last_checked=NOW() WHERE node_id=?`, status, nodeID)
	return err
}

// GetNodes returns all registered nodes ordered by node_id.
func (m *Manager) GetNodes() ([]NodeInfo, error) {
	rows, err := m.db.Query(
		`SELECT node_id,url,role,status,last_checked FROM nodes ORDER BY node_id`,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var nodes []NodeInfo
	for rows.Next() {
		var n NodeInfo
		if err := rows.Scan(&n.NodeID, &n.URL, &n.Role, &n.Status, &n.LastChecked); err != nil {
			return nil, err
		}
		nodes = append(nodes, n)
	}
	if nodes == nil {
		nodes = []NodeInfo{}
	}
	return nodes, nil
}

// CreateTableDef persists a new table definition and its shard mappings inside a transaction.
func (m *Manager) CreateTableDef(tableName string, columns []ColumnDef, shardCount int, nodeIDs []string) error {
	var count int
	if err := m.db.QueryRow(`SELECT COUNT(*) FROM table_definitions WHERE table_name=?`, tableName).Scan(&count); err != nil {
		return err
	}
	if count > 0 {
		return ErrTableAlreadyExists
	}

	primaryKey := ""
	if len(columns) > 0 {
		primaryKey = columns[0].Name
	}
	colJSON, err := json.Marshal(columns)
	if err != nil {
		return err
	}

	tx, err := m.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if _, err = tx.Exec(
		`INSERT INTO table_definitions (table_name,columns_json,primary_key,shard_count,created_at) VALUES(?,?,?,?,NOW())`,
		tableName, string(colJSON), primaryKey, shardCount,
	); err != nil {
		return err
	}

	for i := 0; i < shardCount; i++ {
		nodeID := nodeIDs[i%len(nodeIDs)]
		replicaID := ""
		if len(nodeIDs) > 1 {
			replicaID = nodeIDs[(i+1)%len(nodeIDs)]
		}
		if _, err = tx.Exec(
			`INSERT INTO shard_mappings (table_name,shard_id,node_id,replica_id) VALUES(?,?,?,?)`,
			tableName, i, nodeID, replicaID,
		); err != nil {
			return err
		}
	}

	_, _ = tx.Exec(
		`INSERT INTO replication_log (event_type,table_name,detail) VALUES('CREATE_TABLE',?,?)`,
		tableName, fmt.Sprintf("shards=%d nodes=%s", shardCount, strings.Join(nodeIDs, ",")),
	)
	return tx.Commit()
}

// DropTableDef removes a table definition and its shard mappings.
func (m *Manager) DropTableDef(tableName string) error {
	tx, err := m.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if _, err := tx.Exec(`DELETE FROM table_definitions WHERE table_name=?`, tableName); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM shard_mappings WHERE table_name=?`, tableName); err != nil {
		return err
	}

	_, _ = tx.Exec(
		`INSERT INTO replication_log (event_type,table_name,detail) VALUES('DROP_TABLE',?,'table deleted')`,
		tableName,
	)
	return tx.Commit()
}

// GetTableDef fetches a single table definition by name.
func (m *Manager) GetTableDef(tableName string) (*TableDefinition, error) {
	var td TableDefinition
	var colJSON string
	err := m.db.QueryRow(
		`SELECT table_name,columns_json,primary_key,shard_count,created_at FROM table_definitions WHERE table_name=?`,
		tableName,
	).Scan(&td.TableName, &colJSON, &td.PrimaryKey, &td.ShardCount, &td.CreatedAt)
	if err == sql.ErrNoRows {
		return nil, fmt.Errorf("table %q not found", tableName)
	}
	if err != nil {
		return nil, err
	}
	return &td, json.Unmarshal([]byte(colJSON), &td.Columns)
}

// GetAllTableDefs returns every table definition ordered by name.
func (m *Manager) GetAllTableDefs() ([]*TableDefinition, error) {
	rows, err := m.db.Query(
		`SELECT table_name,columns_json,primary_key,shard_count,created_at FROM table_definitions ORDER BY table_name`,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var defs []*TableDefinition
	for rows.Next() {
		var td TableDefinition
		var colJSON string
		if err := rows.Scan(&td.TableName, &colJSON, &td.PrimaryKey, &td.ShardCount, &td.CreatedAt); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(colJSON), &td.Columns); err != nil {
			return nil, err
		}
		defs = append(defs, &td)
	}
	if defs == nil {
		defs = []*TableDefinition{}
	}
	return defs, nil
}

// GetShardMapping fetches the shard-to-node mapping for the given table and shard ID.
func (m *Manager) GetShardMapping(tableName string, shardID int) (*ShardMapping, error) {
	var sm ShardMapping
	err := m.db.QueryRow(
		`SELECT table_name,shard_id,node_id,replica_id FROM shard_mappings WHERE table_name=? AND shard_id=?`,
		tableName, shardID,
	).Scan(&sm.TableName, &sm.ShardID, &sm.NodeID, &sm.ReplicaID)
	if err == sql.ErrNoRows {
		return nil, fmt.Errorf("shard %d for table %q not found", shardID, tableName)
	}
	return &sm, err
}

// GetAllShardMappings returns all shard mappings for a table.
func (m *Manager) GetAllShardMappings(tableName string) ([]ShardMapping, error) {
	rows, err := m.db.Query(
		`SELECT table_name,shard_id,node_id,replica_id FROM shard_mappings WHERE table_name=? ORDER BY shard_id`,
		tableName,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var mappings []ShardMapping
	for rows.Next() {
		var sm ShardMapping
		if err := rows.Scan(&sm.TableName, &sm.ShardID, &sm.NodeID, &sm.ReplicaID); err != nil {
			return nil, err
		}
		mappings = append(mappings, sm)
	}
	if mappings == nil {
		mappings = []ShardMapping{}
	}
	return mappings, nil
}

// PromoteReplicaForAllTables promotes replica nodes to primary for all shards
// that were served by failedNodeID. It makes the failedNodeID the new replica
// so that writes during its downtime are queued and replayed when it recovers.
func (m *Manager) PromoteReplicaForAllTables(failedNodeID string) error {
	// Step 1: promote replica → primary, and set the failed primary as the new replica.
	_, err := m.db.Exec(
		`UPDATE shard_mappings SET node_id=replica_id, replica_id=? WHERE node_id=? AND replica_id != ''`,
		failedNodeID, failedNodeID,
	)
	if err != nil {
		return err
	}
	// Step 2: For shards where the failed node was already the replica, do nothing.
	// We want to retain it as the replica so writes are queued.
	_, _ = m.db.Exec(
		`INSERT INTO replication_log (event_type,node_id,detail) VALUES('FAILOVER',?,'replica promoted, failed node kept as replica for queueing')`,
		failedNodeID,
	)
	return nil
}

// LogEvent persists a system event to the replication log.
func (m *Manager) LogEvent(eventType, tableName, nodeID, detail string) {
	_, _ = m.db.Exec(
		`INSERT INTO replication_log (event_type,table_name,node_id,detail) VALUES(?,?,?,?)`,
		eventType, tableName, nodeID, detail,
	)
}

// GetReplicationLog returns the most recent log entries (newest first).
func (m *Manager) GetReplicationLog(limit int) ([]map[string]interface{}, error) {
	rows, err := m.db.Query(
		`SELECT id,event_type,table_name,node_id,COALESCE(detail,''),created_at
		 FROM replication_log ORDER BY id DESC LIMIT ?`, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var logs []map[string]interface{}
	for rows.Next() {
		var id int64
		var eventType, tableName, nodeID, detail string
		var createdAt time.Time
		if err := rows.Scan(&id, &eventType, &tableName, &nodeID, &detail, &createdAt); err != nil {
			return nil, err
		}
		logs = append(logs, map[string]interface{}{
			"id": id, "event_type": eventType, "table_name": tableName,
			"node_id": nodeID, "detail": detail, "created_at": createdAt,
		})
	}
	if logs == nil {
		logs = []map[string]interface{}{}
	}
	return logs, nil
}

// ComputeShard returns the shard index for a given key using FNV-1a hashing.
func ComputeShard(key string, shardCount int) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32()) % shardCount
}

// EnqueueReplication saves a failed replication write to be retried later.
func (m *Manager) EnqueueReplication(nodeID, sqlQuery string, args []interface{}) error {
	argsJSON, err := json.Marshal(args)
	if err != nil {
		return err
	}
	_, err = m.db.Exec(
		`INSERT INTO replication_queue (node_id, sql_query, args_json) VALUES (?, ?, ?)`,
		nodeID, sqlQuery, string(argsJSON),
	)
	return err
}

// GetAndClearQueue retrieves all queued replication writes for a node and deletes them.
// This is called when a node comes back online to replay missed writes.
func (m *Manager) GetAndClearQueue(nodeID string) ([]map[string]interface{}, error) {
	tx, err := m.db.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	rows, err := tx.Query(`SELECT id, sql_query, args_json FROM replication_queue WHERE node_id=? ORDER BY id ASC`, nodeID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var queued []map[string]interface{}
	var ids []int64
	for rows.Next() {
		var id int64
		var sqlQuery, argsJSON string
		if err := rows.Scan(&id, &sqlQuery, &argsJSON); err != nil {
			return nil, err
		}
		var args []interface{}
		if err := json.Unmarshal([]byte(argsJSON), &args); err == nil {
			queued = append(queued, map[string]interface{}{
				"sql":  sqlQuery,
				"args": args,
			})
			ids = append(ids, id)
		}
	}

	if len(ids) > 0 {
		// Delete the retrieved items
		args := make([]interface{}, len(ids))
		placeholders := make([]string, len(ids))
		for i, id := range ids {
			args[i] = id
			placeholders[i] = "?"
		}
		deleteQuery := fmt.Sprintf(`DELETE FROM replication_queue WHERE id IN (%s)`, strings.Join(placeholders, ","))
		if _, err := tx.Exec(deleteQuery, args...); err != nil {
			return nil, err
		}
	}

	return queued, tx.Commit()
}
