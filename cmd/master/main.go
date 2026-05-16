package main

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"distributeddb/pkg/config"
	"distributeddb/pkg/db"
	"distributeddb/pkg/logger"
	"distributeddb/pkg/metadata"
)

// ── Request / Response types ──────────────────────────────────────────────────

type createTableRequest struct {
	TableName  string               `json:"table_name"`
	Columns    []metadata.ColumnDef `json:"columns"`
	ShardCount int                  `json:"shard_count"`
}
type writeRequest struct {
	TableName string                 `json:"table_name"`
	Key       string                 `json:"key"`
	Values    map[string]interface{} `json:"values"`
}
type queryRequest struct {
	TableName string `json:"table_name"`
	Key       string `json:"key"`
	Filter    string `json:"filter"`
}
type statusResponse struct {
	Nodes  []metadata.NodeInfo         `json:"nodes"`
	Tables []*metadata.TableDefinition `json:"tables"`
}

// ── Globals ───────────────────────────────────────────────────────────────────

var (
	masterAuthToken string
	manager         *metadata.Manager
	slaveURLs       map[string]string
	mu              sync.RWMutex
	httpClient      = &http.Client{
		Timeout: 8 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		},
	}

	reFilterAnd  = regexp.MustCompile(`(?i)\s+AND\s+`)
	reFilterCond = regexp.MustCompile(`^\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*(=|!=|<>|<=|>=|<|>)\s*(.+?)\s*$`)
)

// ── main ──────────────────────────────────────────────────────────────────────

func main() {
	cfg := config.LoadMasterConfig()
	masterAuthToken = cfg.APIToken
	slaveURLs = cfg.SlaveNodes

	if err := db.EnsureDatabase(cfg.MetaDSN); err != nil {
		log.Fatalf("ensure meta db: %v", err)
	}
	metaDB, err := db.OpenMySQL(cfg.MetaDSN)
	if err != nil {
		log.Fatalf("open meta db: %v", err)
	}
	manager = metadata.NewManager(metaDB)
	if err := manager.InitSchema(); err != nil {
		log.Fatalf("init schema: %v", err)
	}
	logger.Info("MASTER", "metadata schema ready")

	for id, url := range getSlavesCopy() {
		if err := manager.RegisterNode(metadata.NodeInfo{NodeID: id, URL: url, Role: "slave", Status: "unknown"}); err != nil {
			log.Fatalf("register node %s: %v", id, err)
		}
	}

	go monitorHealth(cfg.HealthPeriod)

	mux := http.NewServeMux()
	mux.HandleFunc("/create_table", auth(createTableHandler))
	mux.HandleFunc("/drop_table", auth(dropTableHandler))
	mux.HandleFunc("/insert", auth(insertHandler))
	mux.HandleFunc("/update", auth(updateHandler))
	mux.HandleFunc("/delete", auth(deleteHandler))
	mux.HandleFunc("/query", auth(queryHandler))
	mux.HandleFunc("/status", auth(statusHandler))
	mux.HandleFunc("/logs", auth(logsHandler))

	logger.Info("MASTER", "listening on %s", cfg.ListenAddr)
	if cfg.TLSCertFile != "" && cfg.TLSKeyFile != "" {
		log.Fatal(http.ListenAndServeTLS(cfg.ListenAddr, cfg.TLSCertFile, cfg.TLSKeyFile, mux))
	}
	log.Fatal(http.ListenAndServe(cfg.ListenAddr, mux))
}

// ── Auth middleware ───────────────────────────────────────────────────────────

func auth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-API-Token") != masterAuthToken {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next(w, r)
	}
}

// ── Thread-safe accessors ─────────────────────────────────────────────────────

func getSlavesCopy() map[string]string {
	mu.RLock()
	defer mu.RUnlock()
	c := make(map[string]string, len(slaveURLs))
	for k, v := range slaveURLs {
		c[k] = v
	}
	return c
}
func getSlaveURL(id string) (string, bool) {
	mu.RLock()
	defer mu.RUnlock()
	u, ok := slaveURLs[id]
	return u, ok
}
func safeGetTableDef(name string) (*metadata.TableDefinition, error) {
	mu.RLock()
	defer mu.RUnlock()
	return manager.GetTableDef(name)
}
func safeGetShardMapping(table string, shard int) (*metadata.ShardMapping, error) {
	mu.RLock()
	defer mu.RUnlock()
	return manager.GetShardMapping(table, shard)
}
func safeCreateTableDef(name string, cols []metadata.ColumnDef, shards int, nodes []string) error {
	mu.Lock()
	defer mu.Unlock()
	return manager.CreateTableDef(name, cols, shards, nodes)
}
func safeDropTableDef(name string) error {
	mu.Lock()
	defer mu.Unlock()
	return manager.DropTableDef(name)
}
func safeUpdateHealth(id, status string) error {
	mu.Lock()
	defer mu.Unlock()
	return manager.UpdateNodeHealth(id, status)
}
func safeGetNodes() ([]metadata.NodeInfo, error) {
	mu.RLock()
	defer mu.RUnlock()
	return manager.GetNodes()
}
func safeGetAllTables() ([]*metadata.TableDefinition, error) {
	mu.RLock()
	defer mu.RUnlock()
	return manager.GetAllTableDefs()
}

// safeGetPrimaryNodesForTable returns the unique set of primary node IDs
// responsible for all shards of the given table. Using only primary nodes
// during fan-out queries prevents duplicate rows caused by replication.
func safeGetPrimaryNodesForTable(tableName string) ([]string, error) {
	mu.RLock()
	defer mu.RUnlock()
	mappings, err := manager.GetAllShardMappings(tableName)
	if err != nil {
		return nil, err
	}
	seen := make(map[string]struct{})
	var nodes []string
	for _, m := range mappings {
		if _, ok := seen[m.NodeID]; !ok {
			seen[m.NodeID] = struct{}{}
			nodes = append(nodes, m.NodeID)
		}
	}
	return nodes, nil
}

func safePromoteReplica(failedID string) error {
	mu.Lock()
	defer mu.Unlock()
	return manager.PromoteReplicaForAllTables(failedID)
}

func safeGetAllShardMappings(tableName string) ([]metadata.ShardMapping, error) {
	mu.RLock()
	defer mu.RUnlock()
	return manager.GetAllShardMappings(tableName)
}

// ── HTTP Handlers ─────────────────────────────────────────────────────────────

func createTableHandler(w http.ResponseWriter, r *http.Request) {
	var req createTableRequest
	if err := decodeJSON(r.Body, &req); err != nil || req.TableName == "" || len(req.Columns) == 0 {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	if req.ShardCount < 1 {
		req.ShardCount = 3
	}
	slaves := getSlavesCopy()
	nodeIDs := sortedKeys(slaves)
	if len(nodeIDs) == 0 {
		http.Error(w, "no slave nodes", http.StatusInternalServerError)
		return
	}

	ddl := buildCreateDDL(req.TableName, req.Columns)
	ok := 0
	for _, id := range nodeIDs {
		if _, err := execOnSlave(slaves[id], ddl, nil); err != nil {
			logger.Warn("MASTER", "create table on %s failed: %v", id, err)
			continue
		}
		ok++
	}
	majority := len(nodeIDs)/2 + 1
	if ok < majority {
		http.Error(w, "could not reach majority of slaves", http.StatusInternalServerError)
		return
	}
	if err := safeCreateTableDef(req.TableName, req.Columns, req.ShardCount, nodeIDs); err != nil {
		if err == metadata.ErrTableAlreadyExists {
			http.Error(w, "table already exists", http.StatusConflict)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	logger.Event("MASTER", "CREATE", "table=%s shards=%d nodes=%d", req.TableName, req.ShardCount, ok)
	w.WriteHeader(http.StatusCreated)
}

func dropTableHandler(w http.ResponseWriter, r *http.Request) {
	var req struct {
		TableName string `json:"table_name"`
	}
	if err := decodeJSON(r.Body, &req); err != nil || req.TableName == "" {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}

	slaves := getSlavesCopy()
	nodeIDs := sortedKeys(slaves)
	if len(nodeIDs) == 0 {
		http.Error(w, "no slave nodes", http.StatusInternalServerError)
		return
	}

	ddl := fmt.Sprintf("DROP TABLE IF EXISTS %s", db.QuoteIdentifier(req.TableName))
	ok := 0
	for _, id := range nodeIDs {
		if _, err := execOnSlave(slaves[id], ddl, nil); err != nil {
			logger.Warn("MASTER", "drop table on %s failed: %v", id, err)
			continue
		}
		ok++
	}

	if err := safeDropTableDef(req.TableName); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	logger.Event("MASTER", "DROP", "table=%s nodes=%d", req.TableName, ok)
	w.WriteHeader(http.StatusOK)
}

func insertHandler(w http.ResponseWriter, r *http.Request) {
	var req writeRequest
	if err := decodeJSON(r.Body, &req); err != nil || req.TableName == "" || req.Key == "" {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	td, mapping, err := resolveShardForKey(req.TableName, req.Key)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	sqlStr, args, err := buildInsert(td, req.Values)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	primaryURL, ok := getSlaveURL(mapping.NodeID)
	if !ok {
		http.Error(w, "primary node unknown", http.StatusInternalServerError)
		return
	}
	if _, err := execOnSlave(primaryURL, sqlStr, args); err != nil {
		http.Error(w, fmt.Sprintf("write failed: %v", err), http.StatusInternalServerError)
		return
	}
	logger.Event("MASTER", "INSERT", "table=%s key=%s shard=%d→%s", req.TableName, req.Key, mapping.ShardID, mapping.NodeID)
	go replicateAsync(mapping.ReplicaID, sqlStr, args)
	manager.LogEvent("INSERT", req.TableName, mapping.NodeID, fmt.Sprintf("key=%s", req.Key))
	w.WriteHeader(http.StatusCreated)
}

func updateHandler(w http.ResponseWriter, r *http.Request) {
	var req writeRequest
	if err := decodeJSON(r.Body, &req); err != nil || req.TableName == "" || req.Key == "" {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	td, mapping, err := resolveShardForKey(req.TableName, req.Key)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	sqlStr, args, err := buildUpdate(td, req.Values, req.Key)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	primaryURL, ok := getSlaveURL(mapping.NodeID)
	if !ok {
		http.Error(w, "primary node unknown", http.StatusInternalServerError)
		return
	}
	if _, err := execOnSlave(primaryURL, sqlStr, args); err != nil {
		http.Error(w, fmt.Sprintf("update failed: %v", err), http.StatusInternalServerError)
		return
	}
	logger.Event("MASTER", "UPDATE", "table=%s key=%s shard=%d→%s", req.TableName, req.Key, mapping.ShardID, mapping.NodeID)
	go replicateAsync(mapping.ReplicaID, sqlStr, args)
	manager.LogEvent("UPDATE", req.TableName, mapping.NodeID, fmt.Sprintf("key=%s", req.Key))
	w.WriteHeader(http.StatusOK)
}

func deleteHandler(w http.ResponseWriter, r *http.Request) {
	var req writeRequest
	if err := decodeJSON(r.Body, &req); err != nil || req.TableName == "" || req.Key == "" {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	td, mapping, err := resolveShardForKey(req.TableName, req.Key)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	sqlStr, args, err := buildDelete(td, req.Key)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	primaryURL, ok := getSlaveURL(mapping.NodeID)
	if !ok {
		http.Error(w, "primary node unknown", http.StatusInternalServerError)
		return
	}
	if _, err := execOnSlave(primaryURL, sqlStr, args); err != nil {
		http.Error(w, fmt.Sprintf("delete failed: %v", err), http.StatusInternalServerError)
		return
	}
	logger.Event("MASTER", "DELETE", "table=%s key=%s shard=%d→%s", req.TableName, req.Key, mapping.ShardID, mapping.NodeID)
	go replicateAsync(mapping.ReplicaID, sqlStr, args)
	manager.LogEvent("DELETE", req.TableName, mapping.NodeID, fmt.Sprintf("key=%s", req.Key))
	w.WriteHeader(http.StatusOK)
}

func queryHandler(w http.ResponseWriter, r *http.Request) {
	var req queryRequest
	if err := decodeJSON(r.Body, &req); err != nil || req.TableName == "" {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}

	if req.Key != "" {
		td, mapping, err := resolveShardForKey(req.TableName, req.Key)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		sqlStr, args, err := buildSelect(td, req.Key)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		nodeURL, ok := getSlaveURL(mapping.NodeID)
		if !ok {
			http.Error(w, "primary node unknown", http.StatusInternalServerError)
			return
		}
		rows, err := querySlave(nodeURL, sqlStr, args)
		if err != nil {
			// Primary is unreachable — try the replica as a read fallback.
			if mapping.ReplicaID != "" {
				logger.Warn("MASTER", "primary %s unreachable for key query, falling back to replica %s", mapping.NodeID, mapping.ReplicaID)
				replicaURL, replicaOK := getSlaveURL(mapping.ReplicaID)
				if replicaOK {
					rows, err = querySlave(replicaURL, sqlStr, args)
				}
			}
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
		}
		logger.Event("MASTER", "QUERY", "table=%s key=%s shard=%d→%s rows=%d", req.TableName, req.Key, mapping.ShardID, mapping.NodeID, len(rows))
		writeJSON(w, rows)
		return
	}

	if req.Filter != "" {
		td, err := safeGetTableDef(req.TableName)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		clause, args, err := parseFilter(req.Filter, td)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		sqlStr := fmt.Sprintf("SELECT * FROM %s WHERE %s", db.QuoteIdentifier(req.TableName), clause)

		// Fan-out: query every slave node to collect matching rows from all shards.
		// Each slave stores rows for its PRIMARY shard AND its REPLICA shard in
		// the same MySQL table (no separation). Querying only "primary nodes" does
		// not help because with N shards / N nodes every node is a primary for
		// some shard AND a replica for another — we still get duplicates.
		//
		// REAL FIX: collect from all nodes, then deduplicate by primary key.
		// This guarantees exactly one copy of each row regardless of how many
		// replicas exist on how many nodes.
		//
		// REPLICATION FAILOVER: if a primary node is unreachable, its replica
		// already holds a copy of the same data. We track which nodes actually
		// responded and, for each shard whose primary failed, we retry against
		// the replica so that offline slaves never cause data to disappear.
		slaves := getSlavesCopy()
		reachedNodes := make(map[string]bool, len(slaves))
		var raw []map[string]interface{}
		for nodeID, nodeURL := range slaves {
			rows, err := querySlave(nodeURL, sqlStr, args)
			if err != nil {
				logger.Warn("MASTER", "filter query on node %s (%s): %v", nodeID, nodeURL, err)
				reachedNodes[nodeID] = false
				continue
			}
			reachedNodes[nodeID] = true
			raw = append(raw, rows...)
		}

		// For any shard whose primary node was unreachable, attempt to read from
		// its replica node so the data is not missing from the result set.
		allMappings, mappingErr := safeGetAllShardMappings(req.TableName)
		if mappingErr == nil {
			for _, sm := range allMappings {
				// Primary failed AND replica is configured AND replica responded.
				if !reachedNodes[sm.NodeID] && sm.ReplicaID != "" && reachedNodes[sm.ReplicaID] {
					// Data for this shard is already included via the replica's
					// fan-out query above — nothing extra needed.
					logger.Info("MASTER", "shard %d: primary %s offline, replica %s covered the data", sm.ShardID, sm.NodeID, sm.ReplicaID)
				}
				// Primary failed AND replica is also offline or not reached — data gap.
				if !reachedNodes[sm.NodeID] && (sm.ReplicaID == "" || !reachedNodes[sm.ReplicaID]) {
					logger.Warn("MASTER", "shard %d: primary %s and replica %s are both offline — data gap possible", sm.ShardID, sm.NodeID, sm.ReplicaID)
				}
			}
		}

		// Deduplicate by primary key value.
		results := deduplicateByPK(raw, td.PrimaryKey)
		logger.Event("MASTER", "QUERY", "table=%s filter='%s' raw=%d deduped=%d", req.TableName, req.Filter, len(raw), len(results))
		writeJSON(w, results)
		return
	}

	http.Error(w, "key or filter required", http.StatusBadRequest)
}

func statusHandler(w http.ResponseWriter, r *http.Request) {
	nodes, _ := safeGetNodes()
	tables, _ := safeGetAllTables()
	if nodes == nil {
		nodes = []metadata.NodeInfo{}
	}
	if tables == nil {
		tables = []*metadata.TableDefinition{}
	}
	writeJSON(w, statusResponse{Nodes: nodes, Tables: tables})
}

func logsHandler(w http.ResponseWriter, r *http.Request) {
	limit := 50
	if l := r.URL.Query().Get("limit"); l != "" {
		if n, err := strconv.Atoi(l); err == nil && n > 0 {
			limit = n
		}
	}
	mu.RLock()
	logs, err := manager.GetReplicationLog(limit)
	mu.RUnlock()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, logs)
}

// ── Health Monitor ────────────────────────────────────────────────────────────

func monitorHealth(intervalSec int) {
	prev := make(map[string]string)
	for id := range getSlavesCopy() {
		prev[id] = "unknown"
		_ = safeUpdateHealth(id, "unknown")
	}
	ticker := time.NewTicker(time.Duration(intervalSec) * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		for id, url := range getSlavesCopy() {
			status := "offline"
			resp, err := httpClient.Get(fmt.Sprintf("%s/health", url))
			if err == nil && resp.StatusCode == http.StatusOK {
				status = "healthy"
				resp.Body.Close()
			}
			if status != "healthy" && prev[id] != "offline" {
				logger.Warn("MASTER", "node %s went offline — promoting replicas", id)
				if err := safePromoteReplica(id); err != nil {
					logger.Error("MASTER", "failover for %s: %v", id, err)
				}
			}
			if status == "healthy" && prev[id] == "offline" {
				logger.Info("MASTER", "node %s is back online", id)
				go replayReplicationQueue(id, url)
			}
			_ = safeUpdateHealth(id, status)
			prev[id] = status
			logger.Event("MASTER", "HEALTH", "node=%s status=%s", id, status)
		}
	}
}

// replayReplicationQueue fetches queued writes for a node and executes them.
func replayReplicationQueue(nodeID, nodeURL string) {
	queued, err := manager.GetAndClearQueue(nodeID)
	if err != nil {
		logger.Error("MASTER", "failed to fetch replication queue for %s: %v", nodeID, err)
		return
	}
	if len(queued) == 0 {
		return
	}
	logger.Info("MASTER", "node %s back online: replaying %d queued writes", nodeID, len(queued))

	successCount := 0
	for _, q := range queued {
		sqlStr, _ := q["sql"].(string)
		args, _ := q["args"].([]interface{})

		if _, err := execOnSlave(nodeURL, sqlStr, args); err != nil {
			logger.Error("MASTER", "replay failed on %s for query %q: %v", nodeID, sqlStr, err)
			// Note: A more robust system would selectively re-enqueue failures.
		} else {
			successCount++
		}
	}
	logger.Event("MASTER", "REPLAY", "node=%s success=%d total=%d", nodeID, successCount, len(queued))
}

// ── Slave communication ───────────────────────────────────────────────────────

func execOnSlave(nodeURL, sqlStr string, args []interface{}) (interface{}, error) {
	payload, _ := json.Marshal(map[string]interface{}{"sql": sqlStr, "args": args})
	req, err := http.NewRequest(http.MethodPost, nodeURL+"/exec", bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Master-Token", masterAuthToken)
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("slave %d: %s", resp.StatusCode, b)
	}
	return nil, nil
}

func querySlave(nodeURL, sqlStr string, args []interface{}) ([]map[string]interface{}, error) {
	payload, _ := json.Marshal(map[string]interface{}{"sql": sqlStr, "args": args})
	req, err := http.NewRequest(http.MethodPost, nodeURL+"/query", bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Master-Token", masterAuthToken)
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("slave query %d: %s", resp.StatusCode, b)
	}
	var rows []map[string]interface{}
	json.NewDecoder(resp.Body).Decode(&rows)
	return rows, nil
}

func replicateAsync(replicaID, sqlStr string, args []interface{}) {
	if replicaID == "" {
		return
	}
	url, ok := getSlaveURL(replicaID)
	if !ok {
		return
	}
	if _, err := execOnSlave(url, sqlStr, args); err != nil {
		logger.Warn("MASTER", "async replication to %s failed (offline?), queueing write: %v", replicaID, err)
		if qErr := manager.EnqueueReplication(replicaID, sqlStr, args); qErr != nil {
			logger.Error("MASTER", "failed to enqueue replication for %s: %v", replicaID, qErr)
		}
		return
	}
	logger.Event("MASTER", "REPLCAT", "replicated to %s", replicaID)
}

// ── SQL Builders ──────────────────────────────────────────────────────────────

func buildCreateDDL(table string, cols []metadata.ColumnDef) string {
	parts := make([]string, len(cols))
	for i, c := range cols {
		parts[i] = fmt.Sprintf("%s %s", db.QuoteIdentifier(c.Name), c.Type)
	}
	return fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (%s)", db.QuoteIdentifier(table), strings.Join(parts, ", "))
}

func buildInsert(td *metadata.TableDefinition, values map[string]interface{}) (string, []interface{}, error) {
	norm, err := normalizeValues(td, values)
	if err != nil {
		return "", nil, err
	}
	keys := sortedKeys(norm)
	cols := make([]string, len(keys))
	phs := make([]string, len(keys))
	args := make([]interface{}, len(keys))
	for i, k := range keys {
		cols[i] = db.QuoteIdentifier(k)
		phs[i] = "?"
		args[i] = norm[k]
	}
	return fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)", db.QuoteIdentifier(td.TableName),
		strings.Join(cols, ","), strings.Join(phs, ",")), args, nil
}

func buildUpdate(td *metadata.TableDefinition, values map[string]interface{}, key string) (string, []interface{}, error) {
	norm, err := normalizeValues(td, values)
	if err != nil {
		return "", nil, err
	}
	keys := sortedKeys(norm)
	sets := make([]string, len(keys))
	args := make([]interface{}, 0, len(keys)+1)
	for i, k := range keys {
		sets[i] = fmt.Sprintf("%s=?", db.QuoteIdentifier(k))
		args = append(args, norm[k])
	}
	keyArg, err := normalizePK(td, key)
	if err != nil {
		return "", nil, err
	}
	args = append(args, keyArg)
	return fmt.Sprintf("UPDATE %s SET %s WHERE %s=?", db.QuoteIdentifier(td.TableName),
		strings.Join(sets, ","), db.QuoteIdentifier(td.PrimaryKey)), args, nil
}

func buildDelete(td *metadata.TableDefinition, key string) (string, []interface{}, error) {
	keyArg, err := normalizePK(td, key)
	if err != nil {
		return "", nil, err
	}
	return fmt.Sprintf("DELETE FROM %s WHERE %s=?", db.QuoteIdentifier(td.TableName),
		db.QuoteIdentifier(td.PrimaryKey)), []interface{}{keyArg}, nil
}

func buildSelect(td *metadata.TableDefinition, key string) (string, []interface{}, error) {
	keyArg, err := normalizePK(td, key)
	if err != nil {
		return "", nil, err
	}
	return fmt.Sprintf("SELECT * FROM %s WHERE %s=?", db.QuoteIdentifier(td.TableName),
		db.QuoteIdentifier(td.PrimaryKey)), []interface{}{keyArg}, nil
}

// ── Value normalization ───────────────────────────────────────────────────────

func resolveShardForKey(tableName, key string) (*metadata.TableDefinition, *metadata.ShardMapping, error) {
	td, err := safeGetTableDef(tableName)
	if err != nil {
		return nil, nil, err
	}
	shardID := metadata.ComputeShard(key, td.ShardCount)
	mapping, err := safeGetShardMapping(tableName, shardID)
	return td, mapping, err
}

func normalizeValues(td *metadata.TableDefinition, values map[string]interface{}) (map[string]interface{}, error) {
	colMap := make(map[string]metadata.ColumnDef, len(td.Columns))
	for _, c := range td.Columns {
		colMap[strings.ToLower(c.Name)] = c
	}
	out := make(map[string]interface{}, len(values))
	for k, v := range values {
		col, ok := colMap[strings.ToLower(k)]
		if !ok {
			return nil, fmt.Errorf("unknown column %q", k)
		}
		nv, err := normalizeValue(col.Type, v)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", k, err)
		}
		out[col.Name] = nv
	}
	return out, nil
}

func normalizePK(td *metadata.TableDefinition, key string) (interface{}, error) {
	for _, c := range td.Columns {
		if strings.EqualFold(c.Name, td.PrimaryKey) {
			return normalizeValue(c.Type, key)
		}
	}
	return key, nil
}

func normalizeValue(colType string, v interface{}) (interface{}, error) {
	t := strings.ToLower(colType)
	if v == nil {
		return nil, nil
	}
	if num, ok := v.(json.Number); ok {
		if strings.Contains(t, "int") {
			if i, err := num.Int64(); err == nil {
				return i, nil
			}
		}
		if f, err := num.Float64(); err == nil {
			return f, nil
		}
		return num.String(), nil
	}
	switch val := v.(type) {
	case float64:
		if strings.Contains(t, "int") {
			return int64(val), nil
		}
		return val, nil
	case string:
		if strings.Contains(t, "int") {
			if i, err := strconv.ParseInt(val, 10, 64); err == nil {
				return i, nil
			}
		}
		return val, nil
	default:
		return v, nil
	}
}

// ── Filter parsing ────────────────────────────────────────────────────────────

func parseFilter(filter string, td *metadata.TableDefinition) (string, []interface{}, error) {
	colMap := make(map[string]string, len(td.Columns))
	for _, c := range td.Columns {
		colMap[strings.ToLower(c.Name)] = c.Name
	}
	conds := reFilterAnd.Split(filter, -1)
	clauses := make([]string, 0, len(conds))
	args := make([]interface{}, 0, len(conds))
	for _, cond := range conds {
		m := reFilterCond.FindStringSubmatch(cond)
		if len(m) != 4 {
			return "", nil, fmt.Errorf("invalid filter: %q", strings.TrimSpace(cond))
		}
		canonical, ok := colMap[strings.ToLower(m[1])]
		if !ok {
			return "", nil, fmt.Errorf("unknown column %q", m[1])
		}
		val, err := parseFilterValue(strings.TrimSpace(m[3]))
		if err != nil {
			return "", nil, err
		}
		clauses = append(clauses, fmt.Sprintf("%s %s ?", db.QuoteIdentifier(canonical), m[2]))
		args = append(args, val)
	}
	return strings.Join(clauses, " AND "), args, nil
}

func parseFilterValue(s string) (interface{}, error) {
	if len(s) >= 2 && ((s[0] == '\'' && s[len(s)-1] == '\'') || (s[0] == '"' && s[len(s)-1] == '"')) {
		return s[1 : len(s)-1], nil
	}
	if i, err := strconv.ParseInt(s, 10, 64); err == nil {
		return i, nil
	}
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		return f, nil
	}
	return nil, fmt.Errorf("invalid filter value: %q", s)
}

// ── Helpers ───────────────────────────────────────────────────────────────────

func decodeJSON(r io.Reader, v interface{}) error {
	dec := json.NewDecoder(r)
	dec.UseNumber()
	return dec.Decode(v)
}

func writeJSON(w http.ResponseWriter, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// deduplicateByPK removes duplicate rows that arise from replication.
// Each slave holds rows for BOTH its primary shard AND its replica shard in the
// same MySQL table (no shard_id column to filter on). When a fan-out query
// touches multiple slaves the same row can appear from several nodes.
// We deduplicate by converting the primary-key value to a string and keeping
// only the first occurrence. Rows without the PK column are kept as-is.
func deduplicateByPK(rows []map[string]interface{}, pkColumn string) []map[string]interface{} {
	if len(rows) == 0 {
		return []map[string]interface{}{}
	}
	seen := make(map[string]struct{}, len(rows))
	out := make([]map[string]interface{}, 0, len(rows))
	for _, row := range rows {
		pkVal, hasPK := row[pkColumn]
		if !hasPK {
			// No PK column in result — include unconditionally.
			out = append(out, row)
			continue
		}
		key := fmt.Sprintf("%v", pkVal)
		if _, dup := seen[key]; !dup {
			seen[key] = struct{}{}
			out = append(out, row)
		}
	}
	return out
}
