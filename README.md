# DistribDB — Educational Distributed Database System

A fully functional distributed database prototype built in **Go**, demonstrating sharding, replication, fault tolerance, health monitoring, and a beautiful web GUI.

---

## Project Description

DistribDB is a university project implementing a distributed database system using Go. It uses MySQL as the underlying storage engine, distributes data across multiple slave nodes via hash-based sharding, replicates writes asynchronously, monitors node health, and automatically promotes replicas on failure.

## Objectives

- Demonstrate core distributed systems concepts (sharding, replication, fault tolerance)
- Implement a 1-master / 3-slave topology communicating over HTTP
- Secure slave communication — only the master can write to slaves
- Provide a real-time web GUI for operations and monitoring

## Technologies Used

| Component | Technology |
|-----------|-----------|
| Language | Go 1.22 |
| Database Engine | MySQL 8+ |
| Driver | `github.com/go-sql-driver/mysql` |
| Transport | HTTP/HTTPS (net/http) |
| Concurrency | goroutines + channels |
| Frontend | HTML5 · Vanilla CSS · Vanilla JS |

---

## System Architecture

```
  ┌─────────────────────────────────────────┐
  │           Client (Browser)               │
  └──────────────────┬──────────────────────┘
                     │ REST (X-Client-Token)
  ┌──────────────────▼──────────────────────┐
  │          API Gateway  :9000              │
  │  · Auth  · CORS  · Reverse Proxy        │
  └──────────────────┬──────────────────────┘
                     │ REST (X-API-Token)
  ┌──────────────────▼──────────────────────┐
  │        Master Node  :8000                │
  │  · Metadata DB (MySQL)                  │
  │  · Shard routing  · Health monitor      │
  │  · Failover promotion                   │
  └─────┬──────────────┬──────────────┬─────┘
        │              │              │  (X-Master-Token)
  ┌─────▼────┐   ┌─────▼────┐   ┌────▼─────┐
  │ Slave 1  │   │ Slave 2  │   │ Slave 3  │
  │  :8001   │   │  :8002   │   │  :8003   │
  │  MySQL   │   │  MySQL   │   │  MySQL   │
  └──────────┘   └──────────┘   └──────────┘
```

## Folder Structure

```
Distributed-Database-Project/
├── cmd/
│   ├── master/main.go      # Master node
│   ├── slave/main.go       # Slave node (run 3 instances)
│   └── gateway/main.go     # API Gateway
├── pkg/
│   ├── config/config.go    # Environment-based config
│   ├── db/mysql.go         # MySQL helpers
│   ├── logger/logger.go    # Colored real-time logger
│   └── metadata/metadata.go # Metadata manager
├── web/
│   ├── index.html          # Web GUI
│   ├── style.css           # Dark-mode styles
│   └── app.js              # Frontend logic
├── start.bat               # One-click Windows launcher
├── go.mod
└── README.md
```

---

## Core Features

### 1. Master Node
- Manages metadata: table schemas, shard mappings, node registry, replication log
- Routes all client requests to the correct slave shard
- Monitors slave health every N seconds (configurable)
- Automatically promotes replica on failure

### 2. Slave Nodes
- Each slave has its own MySQL database
- Only accepts requests bearing the `X-Master-Token` header
- Exposes `/exec` (write), `/query` (read), `/health` endpoints

### 3. API Gateway
- Single entry point for clients
- Validates `X-Client-Token`
- Forwards requests to master with `X-API-Token`
- Serves the web GUI static files

### 4. Sharding
- FNV-1a hash of the primary key value determines the shard
- Shard → node mapping stored in master metadata DB
- Round-robin assignment at table creation

### 5. Replication
- Every write to the primary shard triggers an **async goroutine** that replicates to the replica node
- Does not block the client response

### 6. Health Monitoring & Failover
- Master pings `GET /health` on every slave every `HEALTH_PERIOD_SECONDS`
- On failure detection: `UPDATE shard_mappings SET node_id=replica_id WHERE node_id=<failed>`
- Event logged to `replication_log` table

---

## MySQL Setup

### Create databases for each node

```sql
-- Master metadata DB
CREATE DATABASE IF NOT EXISTS distributed_meta CHARACTER SET utf8mb4;

-- Slave databases
CREATE DATABASE IF NOT EXISTS slave1_db CHARACTER SET utf8mb4;
CREATE DATABASE IF NOT EXISTS slave2_db CHARACTER SET utf8mb4;
CREATE DATABASE IF NOT EXISTS slave3_db CHARACTER SET utf8mb4;
```

> The application will also create these automatically via `CREATE DATABASE IF NOT EXISTS`.

---

## Installation

```powershell
# 1. Download dependencies
go mod tidy

# 2. Build all binaries
go build -o master.exe  ./cmd/master
go build -o slave.exe   ./cmd/slave
go build -o gateway.exe ./cmd/gateway
```

---

## Running

### Option A — One-click (Windows)
Edit `start.bat` to set your MySQL credentials, then double-click it.

### Option B — Manual (4 terminals)

**Terminal 1 — Slave 1**
```powershell
$env:NODE_ID="slave1"; $env:SLAVE_ADDR=":8001"; $env:SLAVE_DB_NAME="slave1_db"
$env:SLAVE_DB_USER="root"; $env:SLAVE_DB_PASS="yourpassword"
$env:MASTER_API_TOKEN="master-secret-token"
.\slave.exe
```

**Terminal 2 — Slave 2**
```powershell
$env:NODE_ID="slave2"; $env:SLAVE_ADDR=":8002"; $env:SLAVE_DB_NAME="slave2_db"
.\slave.exe
```

**Terminal 3 — Slave 3**
```powershell
$env:NODE_ID="slave3"; $env:SLAVE_ADDR=":8003"; $env:SLAVE_DB_NAME="slave3_db"
.\slave.exe
```

**Terminal 4 — Master**
```powershell
$env:MASTER_ADDR=":8000"
$env:META_DB_USER="root"; $env:META_DB_PASS="yourpassword"; $env:META_DB_NAME="distributed_meta"
$env:MASTER_API_TOKEN="master-secret-token"
$env:SLAVE_NODES="slave1=https://127.0.0.1:8001,slave2=https://127.0.0.1:8002,slave3=https://127.0.0.1:8003"
.\master.exe
```

**Terminal 5 — Gateway**
```powershell
$env:GATEWAY_ADDR=":9000"
$env:MASTER_URL="https://127.0.0.1:8000"
$env:MASTER_API_TOKEN="master-secret-token"
$env:CLIENT_API_KEY="client-api-key"
.\gateway.exe
```

Open **https://127.0.0.1:9000** in your browser.

---

## Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `MASTER_ADDR` | `:8000` | Master listen address |
| `META_DB_USER` | `root` | Master metadata DB user |
| `META_DB_PASS` | _(empty)_ | Master metadata DB password |
| `META_DB_NAME` | `distributed_meta` | Master metadata DB name |
| `MASTER_API_TOKEN` | `master-secret-token` | Shared token master↔gateway |
| `SLAVE_NODES` | _(3 local slaves)_ | Comma-separated `id=url` pairs |
| `HEALTH_PERIOD_SECONDS` | `5` | Heartbeat interval |
| `NODE_ID` | `slave1` | Slave node identifier |
| `SLAVE_ADDR` | `:8001` | Slave listen address |
| `SLAVE_DB_NAME` | `slave_db` | Slave MySQL database name |
| `GATEWAY_ADDR` | `:9000` | Gateway listen address |
| `CLIENT_API_KEY` | `client-api-key` | Token for GUI/clients |

---

## API Endpoints

All endpoints go through the Gateway at `http://127.0.0.1:9000/api/`.  
Set header: `X-Client-Token: client-api-key`

| Method | Path | Description |
|--------|------|-------------|
| POST | `/api/create_table` | Create a new distributed table |
| POST | `/api/insert` | Insert a record |
| PUT | `/api/update` | Update a record by key |
| DELETE | `/api/delete` | Delete a record by key |
| POST | `/api/query` | Query by key or filter |
| GET | `/api/status` | Node health + table list |
| GET | `/api/logs?limit=50` | Replication log entries |

---

## Example Requests

### Create a Table
```json
POST /api/create_table
{
  "table_name": "students",
  "shard_count": 3,
  "columns": [
    {"name": "id",    "type": "INT PRIMARY KEY"},
    {"name": "name",  "type": "VARCHAR(100)"},
    {"name": "grade", "type": "FLOAT"}
  ]
}
```

### Insert
```json
POST /api/insert
{ "table_name":"students", "key":"1", "values":{"id":1,"name":"Alice","grade":95.5} }
```

### Query by Key
```json
POST /api/query
{ "table_name":"students", "key":"1" }
```

### Query with Filter
```json
POST /api/query
{ "table_name":"students", "filter":"grade > 90" }
```

### Update
```json
PUT /api/update
{ "table_name":"students", "key":"1", "values":{"grade":98.0} }
```

### Delete
```json
DELETE /api/delete
{ "table_name":"students", "key":"1" }
```

---

## Replication Mechanism

1. Client sends write → Gateway → Master
2. Master computes shard: `FNV-1a(key) % shard_count`
3. Master looks up `(table, shard_id)` → `(node_id, replica_id)`
4. Master executes SQL on **primary** slave (synchronous)
5. Master spawns goroutine to execute same SQL on **replica** slave (async)
6. Event logged to `replication_log`

---

## Fault Tolerance

- Master runs a background goroutine that pings `/health` on all slaves every `HEALTH_PERIOD_SECONDS`
- If a node transitions from `healthy` → `offline`:
  - Master calls `PromoteReplicaForAllTables(failedNodeID)` — a single SQL `UPDATE` that makes every affected shard's replica the new primary
  - Event logged as `FAILOVER`
- When the node comes back online, status is updated to `healthy` (manual re-balancing can be added later)

---

## Future Improvements

- [ ] Consistent hashing for dynamic node addition/removal
- [ ] Write-ahead log (WAL) for durability
- [ ] Synchronous replication mode option
- [ ] Leader election (Raft/Paxos)
- [ ] Re-balancing shards after node recovery
- [ ] TLS certificate auto-generation script
- [ ] Docker Compose deployment
- [ ] Prometheus metrics endpoint
- [ ] Cross-shard JOIN queries
