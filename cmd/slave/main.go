package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"

	"distributeddb/pkg/config"
	"distributeddb/pkg/db"
	"distributeddb/pkg/logger"
)

type execRequest struct {
	SQL  string            `json:"sql"`
	Args []json.RawMessage `json:"args"`
}

var (
	slaveAuthToken string
	nodeID         string
	localDB        *sql.DB
)

func main() {
	cfg := config.LoadSlaveConfig()
	slaveAuthToken = cfg.MasterAPIToken
	nodeID = cfg.NodeID

	if err := db.EnsureDatabase(cfg.MySQLDSN); err != nil {
		log.Fatalf("ensure database: %v", err)
	}
	var err error
	localDB, err = db.OpenMySQL(cfg.MySQLDSN)
	if err != nil {
		log.Fatalf("open mysql: %v", err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/health", healthHandler)
	mux.HandleFunc("/exec", masterOnly(execHandler))
	mux.HandleFunc("/query", masterOnly(queryHandler))

	logger.Info(nodeID, "slave listening on %s", cfg.ListenAddr)
	if cfg.TLSCertFile != "" && cfg.TLSKeyFile != "" {
		log.Fatal(http.ListenAndServeTLS(cfg.ListenAddr, cfg.TLSCertFile, cfg.TLSKeyFile, mux))
	}
	log.Fatal(http.ListenAndServe(cfg.ListenAddr, mux))
}

func masterOnly(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Master-Token") != slaveAuthToken {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next(w, r)
	}
}

func healthHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	fmt.Fprintf(w, `{"status":"healthy","node_id":%q}`, nodeID)
}

func decodeArgs(raw []json.RawMessage) ([]interface{}, error) {
	out := make([]interface{}, 0, len(raw))
	for _, r := range raw {
		var v interface{}
		dec := json.NewDecoder(strings.NewReader(string(r)))
		dec.UseNumber()
		if err := dec.Decode(&v); err != nil {
			return nil, err
		}
		switch x := v.(type) {
		case json.Number:
			if i, err := x.Int64(); err == nil {
				out = append(out, i)
			} else if f, err := x.Float64(); err == nil {
				out = append(out, f)
			} else {
				out = append(out, x.String())
			}
		default:
			out = append(out, v)
		}
	}
	return out, nil
}

func execHandler(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	var req execRequest
	dec := json.NewDecoder(strings.NewReader(string(body)))
	dec.UseNumber()
	if err := dec.Decode(&req); err != nil || req.SQL == "" {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	args, err := decodeArgs(req.Args)
	if err != nil {
		http.Error(w, fmt.Sprintf("invalid args: %v", err), http.StatusBadRequest)
		return
	}
	logger.Event(nodeID, "EXEC", "%s", req.SQL)
	if _, err := localDB.Exec(req.SQL, args...); err != nil {
		logger.Error(nodeID, "exec error: %v", err)
		http.Error(w, fmt.Sprintf("exec error: %v", err), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func queryHandler(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	var req execRequest
	dec := json.NewDecoder(strings.NewReader(string(body)))
	dec.UseNumber()
	if err := dec.Decode(&req); err != nil || req.SQL == "" {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	args, err := decodeArgs(req.Args)
	if err != nil {
		http.Error(w, fmt.Sprintf("invalid args: %v", err), http.StatusBadRequest)
		return
	}
	logger.Event(nodeID, "QUERY", "%s", req.SQL)
	rows, err := localDB.Query(req.SQL, args...)
	if err != nil {
		logger.Error(nodeID, "query error: %v", err)
		http.Error(w, fmt.Sprintf("query error: %v", err), http.StatusInternalServerError)
		return
	}
	defer rows.Close()

	cols, _ := rows.Columns()
	results := make([]map[string]interface{}, 0)
	for rows.Next() {
		vals := make([]interface{}, len(cols))
		ptrs := make([]interface{}, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			http.Error(w, fmt.Sprintf("scan: %v", err), http.StatusInternalServerError)
			return
		}
		row := make(map[string]interface{})
		for i, col := range cols {
			if b, ok := vals[i].([]byte); ok {
				row[col] = string(b)
			} else {
				row[col] = vals[i]
			}
		}
		results = append(results, row)
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(results)
}
