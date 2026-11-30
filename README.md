# Raft Distributed Key-Value Store & Visualizer

A distributed, fault-tolerant key-value store built in Go implementing core components of the Raft consensus algorithm, paired with an interactive real-time cluster visualizer and process orchestrator built in Next.js and TypeScript.

---

## Table of Contents

- [Overview](#overview)
- [Architecture & Design](#architecture--design)
  - [Core Consensus Engine (`raft/`)](#core-consensus-engine-raft)
  - [Storage Engine & WAL (`storage/`)](#storage-engine--wal-storage)
  - [RPC Protocol (`proto/`)](#rpc-protocol-proto)
  - [HTTP API (`main.go`)](#http-api-maingo)
  - [Web Dashboard & Process Manager (`web/`)](#web-dashboard--process-manager-web)
- [Features](#features)
- [Current Implementation Status](#current-implementation-status)
- [Cluster Configuration & Topology](#cluster-configuration--topology)
- [Getting Started](#getting-started)
  - [Prerequisites](#prerequisites)
  - [Running the Web Visualizer (Recommended)](#running-the-web-visualizer-recommended)
  - [Running Nodes Manually from CLI](#running-nodes-manually-from-cli)
- [HTTP API Reference](#http-api-reference)
- [Directory Structure](#directory-structure)
- [Testing](#testing)
- [Performance](#performance)

---

## Overview

This project implements a distributed consensus key-value store based on the Raft consensus protocol. It demonstrates how a multi-node cluster reliably replicates state across nodes, persists logs to disk via a Write-Ahead Log (WAL), safely commits state machine transitions through quorum consensus, and compacts history using log snapshots.

The project consists of two major sub-systems:
1. **Consensus & Storage Node Engine (Go)**: A high-performance Go application managing peer TCP connections, Protobuf RPC serialization, append-only disk logging with CRC validation, snapshots, and a RESTful client interface.
2. **Cluster Visualizer & Manager (Next.js & React)**: A web dashboard that allows operators to launch, stop, monitor, and query cluster nodes in real time, inspect synchronized logs, verify key-value state matrices, and observe cluster consensus events.

---

## Architecture & Design

```
+-------------------------------------------------------------+
|               Next.js Web Visualizer (Port 3000)            |
|   - Real-time Node Status       - Unified Log Matrix        |
|   - Process Manager / Controls  - Key-Value State Matrix    |
|   - Command Dispatcher          - Live Event Stream         |
+-------------------------------------------------------------+
                               |
               HTTP Polling & Command Execution
                               v
+-------------------------------------------------------------+
|                 Cluster Nodes (N1 - N5)                     |
|                                                             |
|   +-------------------+              +------------------+   |
|   |   Node 1 (Leader) |   TCP RPC    | Node 2 (Follower)|   |
|   |  HTTP: :8001      |<------------>| HTTP: :8002      |   |
|   |  TCP:  :7001      | AppendEntries| TCP:  :7002      |   |
|   +-------------------+ InstallSnap- +------------------+   |
|      |        |         shot            |         |         |
|      v        v                         v         v         |
|  [  WAL  ]  [ KV ]                  [  WAL  ]  [ KV ]       |
|  (wal.log)  (State)                 (wal.log)  (State)      |
+-------------------------------------------------------------+
```

### Core Consensus Engine (`raft/`)

- **NodeState (`raft/nodestate.go`)**: Central state container holding node identity, role (`leader`, `follower`, `candidate`), term, commit index, applied index, in-memory log entries, and the applied KV state machine.
- **Leader Operations (`runLeader`)**:
  - Periodically broadcasts heartbeat `AppendEntries` RPCs to all peers.
  - Accepts client mutations via `ClientCh`, assigns monotonically increasing log indices and terms, appends to the local WAL, and initiates parallel replication.
  - Maintains `nextIndex` and `matchIndex` per peer.
  - When an entry is replicated on a quorum (majority) of nodes, advances `CommitIndex`, applies the mutation to the local KV map, and responds to the waiting client request.
  - Detects lagging followers and streams snapshot chunks if the follower requires entries already truncated by log compaction.
- **Follower Operations (`runFollower`)**:
  - Listens for incoming `AppendEntries` and `InstallSnapShot` RPCs.
  - Validates term consistency and verifies log continuity matching `PrevLogIndex` and `PrevLogTerm`.
  - Appends valid entries to the local WAL, updates `CommitIndex` according to the leader's commit level, and applies entries to the local KV map.
  - Returns match/conflict indices to assist the leader in fast backtracking during log synchronization.
- **Transport (`raft/transport.go`, `raft/helpers.go`)**:
  - Asynchronous TCP transport using length-prefixed binary framing (1-byte message type + 8-byte uint64 length + Protobuf payload).
  - Background listener loop and connection reuse per peer.

### Storage Engine & WAL (`storage/`)

- **Storage Layout (`storage/layout.go`)**:
  - Keeps isolated directory structures per process: `data/node-<id>-<port>/`.
  - Subdirectories include `wal/` (active log), `snapshots/` (compacted states), `sstable/`, and `config/` (`config.json`).
- **Write-Ahead Log (`storage/wal.go`)**:
  - Structured binary format with CRC32 checksums for every entry.
  - Immediate `fsync` support or buffered asynchronous writes.
  - Automatic crash recovery: reads and verifies log entries on startup, discarding any corrupted suffix if a crash interrupted a write.
  - Hydrates in-memory log state upon node launch.
- **Snapshot Compaction**:
  - Automatically compacts log history when log length exceeds threshold (`SnapshotThreshold` = 10,000 entries).
  - Encodes point-in-time KV state and snapshot metadata (`LastIncludedIndex`, `LastIncludedTerm`).
  - Implements chunked streaming (`SnapshotChunk`) to send snapshots over TCP without memory exhaustion.

### RPC Protocol (`proto/`)

The wire format is defined via Protocol Buffers in `proto/serialization.proto`:
- **`AppendEntriesArgs` / `AppendEntriesReply`**: Used for leader heartbeats, log entry replication, and log consistency checks.
- **`InstallSnapShotArgs` / `InstallSnapShotReply`**: Used by the leader to stream snapshot chunks to lagging followers.
- **`RequestVoteArgs` / `RequestVoteReply`**: Protocol buffer definitions reserved for Raft leader elections.
- **`KVPair` / `RaftLog`**: Internal structures representing log mutations (`PUT`, `DELETE`).

### HTTP API (`main.go`)

Each node exposes an HTTP REST server for external client interactions and health inspections:
- Supports key-value manipulation (`/put`, `/get`, `/del`).
- Write requests (`/put`, `/del`) must be directed to the leader; requests sent to followers return `503 Service Unavailable` with `node is not the leader`.
- Exposes introspection endpoints (`/state`, `/events`) enabling visualizers to poll live status without mutating consensus state.

### Web Dashboard & Process Manager (`web/`)

- **Dashboard View (`components/dashboard.tsx`)**:
  - **Cluster Header**: Summary metrics showing cluster health, active term, quorum status, and active leader.
  - **Process Controls**: Controls to start, stop, or restart individual nodes, start all, stop all, and rebuild the Go binary.
  - **Command Panel**: Form to issue `PUT`, `GET`, and `DELETE` requests directly to any node in the cluster and inspect HTTP response payloads and execution latencies.
  - **Node Cards**: Displays volatile state for each node (term, role, commit index, applied index, log entry count, KV size, uptime).
  - **Log Matrix**: Side-by-side log comparison across all 5 nodes, highlighting uncommitted vs. committed entries.
  - **KV Matrix**: Cross-cluster comparison of the replicated state machine to ensure linearizable consistency.
  - **Event Feed**: Live event log showing cluster activities (`node.started`, `log.appended`, `log.committed`, etc.).
- **Process Orchestrator (`web/lib/process-manager.ts`)**:
  - Built-in Node.js process supervisor that builds the Go binary (`.raft-demo/raftnode.exe`) and manages child processes, recording stdout/stderr output into a circular buffer for log inspection.

---

## Features

- **Distributed Consensus Log Replication**: Leader accepts client commands, assigns indices, and replicates entries to followers via TCP.
- **Quorum-based Commits**: Entries are marked committed only after successful replication to a majority ($N/2 + 1$) of nodes.
- **Durable Write-Ahead Logging (WAL)**: All entries are written to disk with CRC32 integrity verification before replication ack.
- **Crash Recovery & Repair**: On boot, nodes scan the WAL, verify checksums, discard corrupted entries, and restore in-memory state.
- **Log Compaction & Snapshot Transfer**: Periodic snapshot creation truncates WAL log files. Leaders stream snapshots in chunks to lagging followers.
- **Role & State Machine Isolation**: Clean separation between Raft consensus layer, storage engine, and in-memory key-value state machine.
- **Observability Endpoints**: In-memory ring buffer tracking consensus events and read-only JSON snapshots of node internals.
- **Comprehensive Web Visualizer**: Interactive Next.js UI for real-time monitoring and cluster management.

---

## Current Implementation Status

> [!IMPORTANT]
> **Leader Election is currently NOT implemented.**
>
> - **Current Behavior**: Cluster node roles (`leader`, `follower`) are statically assigned at startup (e.g., Node 1 is initialized with `--role=leader`, and Nodes 2 through 5 are initialized with `--role=follower`).
> - **Candidate State**: `runCandidate` currently serves as a fallback that sleeps and reverts to `follower`, allowing nodes to continue processing incoming `AppendEntries` RPCs without entering election loops or deadlocking.
> - **Protocol Buffers**: While `RequestVoteArgs` and `RequestVoteReply` messages are declared in `proto/serialization.proto`, dynamic election voting and leader election triggers are left for future development.

---

## Cluster Configuration & Topology

The default cluster configuration consists of 5 nodes:

| Node ID | Role     | HTTP Port | TCP Port | Storage Directory            |
|---------|----------|-----------|----------|------------------------------|
| **1**   | Leader   | `:8001`   | `:7001`  | `data/node-1-7001`           |
| **2**   | Follower | `:8002`   | `:7002`  | `data/node-2-7002`           |
| **3**   | Follower | `:8003`   | `:7003`  | `data/node-3-7003`           |
| **4**   | Follower | `:8004`   | `:7004`  | `data/node-4-7004`           |
| **5**   | Follower | `:8005`   | `:7005`  | `data/node-5-7005`           |

---

## Getting Started

### Prerequisites

- **Go**: `1.22+` (configured with `go 1.26+` module settings)
- **Node.js**: `v18.17+` or `v20+`
- **npm** or compatible package manager

---

### Running the Web Visualizer (Recommended)

The web dashboard includes a built-in process manager that will automatically compile the Go binary and start the 5-node cluster.

1. Navigate to the `web` directory:
   ```bash
   cd web
   ```

2. Install frontend dependencies:
   ```bash
   npm install
   ```

3. Launch the development server:
   ```bash
   npm run dev
   ```

4. Open your browser and navigate to:
   ```
   http://localhost:3000
   ```

5. From the dashboard:
   - Click **Start All** to launch all five cluster nodes.
   - Use the **Command Panel** to submit `PUT`, `GET`, and `DELETE` operations.
   - Observe real-time log replication in the **Log Matrix** and state convergence in the **KV Matrix**.

---

### Running Nodes Manually from CLI

You can also run individual nodes directly from the command line:

```bash
# Terminal 1: Launch Node 1 as Leader
go run main.go --id=1 --http=:8001 --tcp=:7001 --role=leader

# Terminal 2: Launch Node 2 as Follower
go run main.go --id=2 --http=:8002 --tcp=:7002 --role=follower

# Terminal 3: Launch Node 3 as Follower
go run main.go --id=3 --http=:8003 --tcp=:7003 --role=follower

# Terminal 4: Launch Node 4 as Follower
go run main.go --id=4 --http=:8004 --tcp=:7004 --role=follower

# Terminal 5: Launch Node 5 as Follower
go run main.go --id=5 --http=:8005 --tcp=:7005 --role=follower
```

---

## HTTP API Reference

All requests accept and return JSON.

### 1. Write / Update Key (`POST /put`)
Appends a `PUT` operation to the leader's log and waits for quorum commit before responding.
*Must be sent to the current leader.*

```bash
curl -X POST http://localhost:8001/put \
  -H "Content-Type: application/json" \
  -d '{"Key": "greeting", "Val": "hello world"}'
```

**Response (`201 Created`):**
```json
{
  "Message": "Key-Val pair created"
}
```

### 2. Read Key (`GET /get`)
Reads a key from the node's committed key-value state machine.

```bash
curl "http://localhost:8001/get?key=greeting"
```

**Response (`200 OK`):**
```json
{
  "key": "greeting",
  "value": "hello world"
}
```

### 3. Delete Key (`DELETE /del`)
Appends a `DELETE` operation to the leader's log and waits for quorum commit before responding.
*Must be sent to the current leader.*

```bash
curl -X DELETE "http://localhost:8001/del?key=greeting"
```

**Response (`200 OK`):**
```json
{
  "msg": "Key successfully deleted"
}
```

### 4. Node State Snapshot (`GET /state`)
Returns a comprehensive read-only snapshot of the node's internal state.

```bash
curl "http://localhost:8001/state?limit=50"
```

**Response (`200 OK`):**
```json
{
  "node": {
    "id": 1,
    "role": "leader",
    "term": 0,
    "commitIndex": 3,
    "appliedIndex": 3,
    "lastIndex": 3,
    "lastTerm": 0,
    "httpAddr": ":8001",
    "tcpAddr": ":7001",
    "kvCount": 1
  },
  "leader": {
    "nextIndex": { ":7002": 4, ":7003": 4, ":7004": 4, ":7005": 4 },
    "matchIndex": { ":7002": 3, ":7003": 3, ":7004": 3, ":7005": 3 }
  },
  "log": [
    { "index": 1, "term": 0, "command": "PUT", "key": "greeting", "value": "hello world", "committed": true }
  ],
  "kv": {
    "greeting": "hello world"
  }
}
```

### 5. Event Stream (`GET /events`)
Returns recent consensus events recorded by the node's event bus.

```bash
curl "http://localhost:8001/events?since=0&limit=10"
```

---

## Directory Structure

```
raft/
|-- data/                         # Persistent storage directories for cluster nodes
|   |-- node-1-7001/
|   |   |-- config/config.json    # Persisted node metadata (term, role, ports)
|   |   |-- snapshots/            # Compacted log snapshots
|   |   `-- wal/wal.log           # Write-ahead log file
|   `-- ...
|-- proto/                        # Protobuf definitions & generated Go code
|   |-- helpers.go
|   |-- serialization.pb.go
|   `-- serialization.proto
|-- raft/                         # Core Raft consensus engine
|   |-- events.go                 # Consensus event bus & audit tracking
|   |-- helpers.go                # Framing, message types, network serialization
|   |-- nodestate.go              # Main consensus state machine & event loops
|   |-- nodestate_test.go         # Consensus unit and integration tests
|   |-- status.go                 # JSON status response models for monitoring
|   `-- transport.go              # TCP socket transport & connection management
|-- storage/                      # Persistence engine
|   |-- config.go                 # Configuration persistence & serialization
|   |-- layout.go                 # Directory layout management
|   |-- layout_test.go            # Layout tests
|   |-- wal.go                    # Write-ahead log with CRC32 & snapshotting
|   `-- wal_test.go               # WAL tests
|-- web/                          # Next.js interactive web visualizer
|   |-- app/                      # Next.js App Router (pages and API routes)
|   |-- components/               # React UI components (Dashboard, Matrices, Controls)
|   |-- lib/                      # Node.js process manager, types, and cluster client
|   |-- package.json
|   `-- tsconfig.json
|-- go.mod
|-- go.sum
|-- main.go                       # Server bootstrap and HTTP REST handler
|-- main_test.go                  # End-to-end HTTP and consensus tests
`-- README.md
```

---

## Testing

Run the full Go test suite covering consensus loops, snapshot streaming, log hydration, and WAL storage:

```bash
go test -v ./...
```

---

## Performance

End-to-end HTTP throughput and latency against a real 5-node cluster, measured
with the load generator in
[`backend/cmd/loadgen`](backend/cmd/loadgen/main.go).

### Method

- **Topology**: 5 nodes (peers `:7001`–`:7005`, HTTP `:8001`–`:8005`), one
  leader, everything on a single host: 16 logical CPUs, 16 GB RAM, Windows,
  Go 1.26.4 windows/amd64. Client and servers share the machine, so these
  numbers describe the software's behaviour rather than a networked
  deployment. (The runs below used `:9001`–`:9005` for HTTP so the dashboard's
  default ports stayed free.)
- **Workload**: closed loop. `c` workers, each issuing the next request as soon
  as the previous response arrives, one request per keep-alive connection, so
  `c` clients means `c` sockets. `GET /get?key=...` reads the leader's
  in-memory map; `POST /put` is a full Raft round trip (WAL append + fsync,
  replicate to a majority, commit, apply).
- **Isolation**: fresh processes and a wiped `data/` directory for every row;
  followers start before the leader so the term stays 0 for the whole run.
- **Window**: 10 s per row, 1,000-key space (`bench-key-0` … `bench-key-999`),
  no errors unless the row says otherwise.
- **Connections**: all `c` connections are opened before the window starts,
  paced by a dial semaphore. Windows loopback accepts only ~2,000
  connections/second and refuses the rest, so an unpaced burst of 10,000 dials
  fails even against a trivial Go HTTP server; the pacing is a harness detail,
  not a server limit.
- **Clock**: `QueryPerformanceCounter` (100 ns resolution). `time.Now` on this
  host had ~500 µs granularity, which would round every read latency down to 0.
- **Percentiles**: nearest-rank over every request that produced an HTTP
  response (2xx and non-2xx alike). Client-side connect failures are counted
  separately and excluded; there were none. Throughput counts successful
  (2xx) requests only.

### Reads (`GET /get`)

| Concurrent clients | Throughput | p50 | p95 | p99 |
|---:|---:|---:|---:|---:|
| 1 | 8,530 req/s | 0.11 ms | 0.15 ms | 0.19 ms |
| 10 | 61,004 req/s | 0.12 ms | 0.44 ms | 0.64 ms |
| 100 | 116,795 req/s | 0.50 ms | 2.81 ms | 4.22 ms |
| 1,000 | 99,165 req/s | 5.09 ms | 26.65 ms | 44.42 ms |
| 10,000 | 62,828 req/s | 134.56 ms | 280.43 ms | 406.58 ms |

### Writes (`POST /put`)

| Concurrent clients | Throughput | Success | p50 | p95 | p99 |
|---:|---:|---:|---:|---:|---:|
| 1 | 150 req/s | 100% | 6.60 ms | 10.17 ms | 10.77 ms |
| 10 | 255 req/s | 100% | 38.04 ms | 48.91 ms | 67.91 ms |
| 100 | 290 req/s | 100% | 348.55 ms | 405.86 ms | 437.53 ms |
| 1,000 | 292 req/s | 100% | 3,433.99 ms | 3,624.75 ms | 3,686.64 ms |
| 10,000 | 147 req/s | 23.2% | 12,948 ms | 17,087 ms | 17,370 ms |

The 10,000-writer row is saturated, not merely slow: 9,719 of 12,655 completed
requests were rejected after the server's 10 s `commandTimeout`, and those
rejections dominate the percentiles. Looking only at the 2,936 successful
writes, p50/p95/p99 were 5,578 / 10,443 / 10,723 ms. The leader kept committing
the accepted backlog after the measurement window (commit index 5,656; the
slowest follower was at 5,321 when the nodes were stopped).

### What the numbers show

- **Reads peak around 117k req/s at 100 clients**, then fall as concurrency
  grows: 1,000 readers contend on `ns.mu.RLock` with each other and with the
  leader's Raft loop, which needs the write lock to apply commits. Beyond 100
  clients p50 goes 0.5 ms → 5.1 ms → 134.6 ms while throughput drops, i.e. the
  server is queueing, not scaling.
- **Writes plateau at ~290/s from 10 clients upward.** Extra clients only add
  queueing delay: p50 goes 38 ms → 349 ms → 3.4 s as clients go 10 → 100 →
  1,000, which matches queue depth ÷ 290 per second almost exactly.
- **The write path serialises on one in-flight AppendEntries per peer.**
  `runLeader` proposes one client command per loop iteration
  (`raft/nodestate.go:894`), each `WAL.WriteEntry` flushes and fsyncs
  (`storage/wal.go:290`, opened with `enableFsync=true`), and
  `sendAppendEntries` returns early while `inflight[addr]` is set
  (`raft/nodestate.go:1221`), so a peer cannot receive a new AppendEntries
  until the previous one is acknowledged. A standalone flush+fsync of 120-byte
  records cost 0.9 ms per entry on this host; the other ~2.5 ms of the measured
  3.4 ms per write is the RPC round trip, the follower's append, and apply.
- **Costs grow quadratically in a burst.** `applyCommittedLocked`
  (`raft/nodestate.go:382`) rescans the whole `entries` slice and the whole
  `pending` map on every commit. With a queue of `n` writes that is O(n²) over
  the run, which contributes to why 10,000 writers collapse into timeouts
  instead of settling at a higher latency.
- **Tail latency has a rare multi-second stall.** The 1,000- and 10,000-client
  read runs each produced a single ~4.1 s request (max 4,126 ms / 4,160 ms)
  while p99 stayed at 44 ms / 407 ms. It did not appear at 100 clients and we
  did not isolate the cause.

### Reproducing

Start the five nodes as described in
[Running Nodes Manually from CLI](#running-nodes-manually-from-cli), then from
`backend/`:

```bash
# reads: seed the key space, then drive 1,000 clients for 10 s
go run ./cmd/loadgen -url http://127.0.0.1:8001 -op get -c 1000 -d 10s -keys 1000 -seed 1000

# writes
go run ./cmd/loadgen -url http://127.0.0.1:8001 -op put -c 1000 -d 10s -keys 1000
```

`loadgen` prints one JSON line per run: throughput, success rate, outcome
counts, and p50/p95/p99 over all completed requests plus success-only
percentiles. Use `-c` for the client count and `-d` for the window.
