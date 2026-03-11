# Multi-Paxos DB: Sharded Transaction Store

A distributed, sharded transaction processing system that implements Multi-Paxos consensus for consistency across replicated database shards. This project combines two-phase commit (2PC) protocols with Paxos consensus to provide strongly consistent distributed transactions.

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Key Components](#key-components)
- [System Design](#system-design)
- [Building the Project](#building-the-project)
- [Running the System](#running-the-system)
- [Configuration](#configuration)
- [Dependencies](#dependencies)

---

## Overview

This project implements a **distributed transaction processing system** with the following characteristics:

- **Sharding**: Data is partitioned across multiple clusters (shards)
- **Multi-Paxos Consensus**: Each shard uses Paxos to ensure consistency among replicas
- **Two-Phase Commit**: Distributed transactions spanning multiple shards use 2PC coordination
- **High Availability**: Servers can tolerate node failures through replication
- **Persistent Storage**: Uses LevelDB for durability and Write-Ahead Logs (WAL) for recovery
- **gRPC Communication**: Asynchronous RPC framework for inter-server and client-server communication

### Use Case

The system models a **bank account transfer application** where:
- Multiple clients perform money transfers between accounts
- Accounts are distributed across sharded clusters
- Transactions may be intra-shard (single cluster) or cross-shard (multiple clusters)
- Strong consistency guarantees are maintained despite server failures and network partitions

---

## Architecture

### High-Level Design

```
┌─────────────────────────────────────────────────────────┐
│                    Client Layer                         │
│  (Single Client Process - 3000 Simulated Clients)       │
└──────────────┬──────────────────────────────────────────┘
               │ gRPC Async RPCs
               │
┌──────────────┴──────────────────────────────────────────┐
│         Distributed Sharded Database                    │
├─────────────────┬──────────────────┬──────────────────┤
│   Cluster 1     │   Cluster 2      │   Cluster 3      │
│  (3 Replicas)   │  (3 Replicas)    │  (3 Replicas)    │
├─────────────────┼──────────────────┼──────────────────┤
│ S1│ S2│ S3 │ S4│ S5│ S6 │ S7│ S8│ S9│
│ │  │  │  │  │  │  │  │  │  │
│ ▼  ▼  ▼  ▼  ▼  ▼  ▼  ▼  ▼  ▼
│ Paxos Consensus (within each cluster)
│ LevelDB + WAL (each replica)
└─────────────────────────────────────────────────────────┘
```

### Cluster Organization

- **3 Clusters**: Each cluster is a shard containing a subset of accounts
- **3 Replicas per Cluster**: Each shard is replicated for high availability
- **Total Servers**: 9 servers (3 clusters × 3 replicas)

### Replication Strategy

- **Intra-Shard Replication**: All operations within a shard go through Paxos consensus
- **Cross-Shard Coordination**: Two-phase commit coordinates transactions spanning multiple shards
- **Fault Tolerance**: Can tolerate up to 1 server failure per cluster (majority is 2/3)

---

## Key Components

### 1. **Client** (`src/client/`)

**File**: `client.h`, `client.cc`

Responsible for:
- Submitting transactions to the system
- Managing asynchronous RPC calls using gRPC completion queues
- Handling transaction responses and measuring performance
- Processing both single-shard and cross-shard transactions
- Implementing the Two-Phase Commit (Prepare → Commit/Abort)

**Key Methods**:
- `processTransactions()`: Submits a batch of transactions
- `sendTransfer()`: Initiates a transaction prepare phase
- `tpcPrepare()`: Sends prepare requests to shard leaders
- `tpcCommit()` / `tpcAbort()`: Sends commit/abort decisions
- `consumeReplies()`: Polls completion queue for responses

**Performance Metrics**:
- Tracks per-transaction latencies
- Separates intra-shard vs cross-shard transaction metrics
- Measures wall-clock time for throughput calculation

---

### 2. **Server** (`src/server/`)

**Files**: `server.h`, `server.cc`, `in_call.h`, `out_call.h`, `wal.h`, `wal.cc`

Implements the core distributed database logic:

#### **ServerImpl** Class
Main server implementation handling:

**Consensus Protocol (Paxos)**:
- `runPaxos()`: Executes the Paxos consensus algorithm
- `processPrepareCall()`: Phase 1a - Prepare request handler
- `processAcceptCall()`: Phase 1b/2a - Accept request handler
- `processCommitCall()`: Phase 2b - Commit request handler
- `processSyncCall()`: Log synchronization for lagging replicas

**Two-Phase Commit**:
- `processTpcPrepare()`: Receives client's prepare request
- `processTpcDecision()`: Executes final commit or abort decision

**Data Management**:
- `updateBalance()`: Updates account balances in LevelDB
- `processGetBalanceCall()`: Query account balance
- `processGetLogsCall()`: Retrieve transaction log
- `processDisconnectCall()`: Simulate server failure/recovery

**Server State**:
- `balances`: Map of client_id → account balance
- `locks`: Set of transaction IDs currently being processed (lock management)
- `db`: LevelDB database for persistence
- `wal`: Write-Ahead Log for crash recovery
- `disconnected`: Map tracking which servers are offline

#### **WAL (Write-Ahead Log)** Class
Ensures durability and recovery:
- Records all decisions before applying to database
- Recovers state on server restart
- Uses LevelDB for persistent storage

#### **InCall** / **OutCall** Classes
Manage gRPC asynchronous communication:
- `InCall`: Handles incoming RPC requests
- `OutCall`: Tracks outgoing RPC requests

---

### 3. **Protocol Definitions** (`src/proto/tpc.proto`)

Defines all RPC messages and services:

**Service: TpcServer**
- **Two-Phase Commit RPCs**:
  - `TpcPrepare(TransferReq) → TransferRes`: Ask shard to prepare
  - `TpcCommit(TpcTid) → Empty`: Tell shard to commit
  - `TpcAbort(TpcTid) → Empty`: Tell shard to abort

- **Paxos Consensus RPCs**:
  - `Prepare(PrepareReq) → PrepareRes`: Phase 1a
  - `Accept(AcceptReq) → AcceptRes`: Phase 2a
  - `Commit(CommitReq) → Empty`: Phase 2b
  - `Sync(SyncReq) → SyncRes`: Log synchronization

- **Application RPCs**:
  - `Transfer(TransferReq) → TransferRes`: Standard transfer
  - `Balance(BalanceReq) → BalanceRes`: Query balance
  - `Logs(Empty) → LogRes`: Get transaction log
  - `Disconnect(DisconnectReq) → Empty`: Simulate faults

**Key Messages**:
- `Transaction`: sender, receiver, amount
- `Ballot`: Paxos ballot number and proposer ID
- `LogEntry`: Recorded transaction in the log

---

### 4. **Types** (`src/types/types.h`)

Defines application-level data structures:
- `Transaction`: (sender_id, receiver_id, amount)
- `WALEntry`: Logged transaction state
- `AppCommand`: User-facing commands (PROCESS_SET, PRINT_BALANCE, etc.)
- `RequestTypes`: Enum for request categorization (TPC_PREPARE, etc.)

---

### 5. **Utilities** (`src/utils/`)

**CSV Reader** (`csv_reader.h`, `csv_reader.cc`):
- Reads transaction workloads from CSV files
- Groups transactions into sets for batch processing
- Tracks client disconnections for fault injection

**Commands Parser** (`commands_parser.h`, `commands_parser.cc`):
- Interactive CLI for manual testing
- Commands: process next set, print balance, shutdown, etc.

**Utils** (`utils.h`, `utils.cc`):
- Helper functions for clustering, string parsing, etc.

---

### 6. **Constants** (`src/constants.h`)

Configuration parameters:
- `total_clients`: 3000 simulated clients
- `num_clusters`: 3 shards
- `cluster_size`: 3 replicas per shard
- Server addresses and IDs map

---

## System Design

### Transaction Flow

#### **Intra-Shard Transaction** (Single Cluster)

```
Client                    Shard Cluster (3 replicas)
  │                                │
  ├─ TpcPrepare ──────────────────>│ (to leader)
  │                                │
  │                           ┌────┴────┬────────┐
  │                           │          │        │
  │   Leader runs Paxos on this transaction
  │   Phase 1a: Prepare        │          │        │
  │   Phase 2a: Accept         │          │        │
  │   Phase 2b: Commit         │          │        │
  │                           │          │        │
  │<──── TransferRes ─────────┤          │        │
  │                           │          │        │
```

#### **Cross-Shard Transaction** (Multiple Clusters)

```
Client                  Shard 1          Shard 2
  │                       │                 │
  ├─ TpcPrepare ─────────>│ (to leader)     │
  │                       │                 │
  │         ┌─────────────┴─────────┐       │
  │         │  Paxos consensus      │       │
  │         └─────────────┬─────────┘       │
  │                       │                 │
  ├─ TpcPrepare ─────────────────────────>│ (to leader)
  │                       │                 │
  │         ┌─────────────────────┬────────┴─┐
  │         │  Paxos consensus    │          │
  │         └─────────────────────┴──────────┘
  │                       │                 │
  │  Both shards prepared?
  │                       │                 │
  ├─ TpcCommit ──────────>│                 │
  │                       ├─ TpcCommit ────>│
  │
  │  Atomicity: All shards commit or all abort
```

### Paxos Consensus Details

Each shard runs **Multi-Paxos** to achieve consensus:

**Phase 1 (Prepare)**:
1. Proposer sends `PrepareReq(ballot_num, sender_id)`
2. Acceptor responds with highest ballot and last value it accepted

**Phase 2a (Accept)**:
1. Proposer sends `AcceptReq(ballot_num, value)` if it has quorum support
2. Acceptor accepts if ballot_num ≥ highest seen

**Phase 2b (Commit)**:
1. Proposer sends `CommitReq(ballot_num, value)` after achieving quorum
2. Learners apply the transaction

**Log Synchronization (Sync)**:
- Lagging replicas request missing log entries from leader
- Ensures all replicas eventually have consistent state

---

### Two-Phase Commit Coordination

For cross-shard transactions:

**Phase 1 (Prepare)**:
- Client sends prepare requests to all participating shard leaders
- Each leader runs Paxos to write transaction to log
- Shard responds with ACK if successful, NACK on conflict/failure

**Phase 2 (Commit/Abort)**:
- If all shards replied with ACK: client sends commit decision
- If any shard replied with NACK: client sends abort decision
- Each shard runs Paxos to commit/abort, then applies to database

**Failure Handling**:
- If shard fails during prepare: transaction times out and aborts
- If shard fails during commit: transaction must complete on recovery
- Write-ahead logs enable idempotent re-execution

---

### Durability & Recovery

**Write-Ahead Log (WAL)**:
- Every transaction is logged before being applied to database
- LevelDB provides persistent storage
- Format: `[TID | OpType | TransactionData | Commit/Abort]`

**Recovery Process**:
1. Server reads WAL from LevelDB on startup
2. Replays transactions to reconstruct state
3. Queries other replicas for missing transactions via Sync RPC
4. Once caught up, server joins consensus

**Idempotency**:
- Transactions include unique TID (timestamp-based)
- Duplicate requests are detected and ignored
- Ensures safe re-execution

---

### Failure Model

The system handles:

✅ **Server Crashes**: Recovery via WAL and replica synchronization  
✅ **Network Partitions**: Majority replicas in a shard continue operating  
✅ **Byzantine Behavior**: NOT handled (assumes honest servers)  
✅ **Client Disconnections**: Simulated via `Disconnect` RPC for testing

---

## Building the Project

### Prerequisites

```bash
# macOS
brew install cmake protobuf grpc leveldb

# Or from source:
# - Protocol Buffers: https://github.com/protocolbuffers/protobuf
# - gRPC: https://github.com/grpc/grpc
# - LevelDB: https://github.com/google/leveldb
```

### Build Commands

```bash
# Navigate to project root
cd /Users/jas/Projects/Systems/MultiPaxosDB-Sharded-Transaction-Store

# Create build directory
mkdir -p build
cd build

# Configure and build
cmake ..
cmake --build . -j$(nproc)
```

### Output

Built executables and libraries will be in the `build/` directory:
- `src/server_main`: Server binary
- `src/client_main`: Client binary
- Various .a (static library) files

---

## Running the System

### 1. Start Servers

Open separate terminals and run servers for each server instance:

```bash
# Terminal 1: Start Server 1 (Cluster 0, Index 0)
./server_main --id=0 --cluster=0 --port=50050

# Terminal 2: Start Server 2 (Cluster 0, Index 1)
./server_main --id=1 --cluster=0 --port=50051

# Terminal 3: Start Server 3 (Cluster 0, Index 2)
./server_main --id=2 --cluster=0 --port=50052

# Terminal 4: Start Server 4 (Cluster 1, Index 0)
./server_main --id=3 --cluster=1 --port=50053

# ... and so on for remaining 5 servers
```

### 2. Run Client

In another terminal, start the client:

```bash
./client_main --workload=transactions.csv
```

### 3. Interactive Commands

Once the client starts, you can issue commands:

```
> process_next_set
[Processes next batch of transactions from CSV]

> balance 123
[Queries account balance for client 123]

> datastore
[Prints all account balances]

> performance
[Prints transaction latencies and throughput]

> shutdown
[Gracefully terminates the client]
```

---

## Configuration

### Key Configuration Parameters

**File**: `src/constants.h`

```cpp
// Number of simulated clients
inline const static int total_clients = 3000;

// Cluster topology
inline static int num_clusters = 3;
inline static int cluster_size = 3;

// Server addresses (populated at runtime)
inline static std::map<std::string, std::string> server_addresses;
inline static std::map<std::string, int> server_ids;
```

### Server Configuration Parameters

**File**: `src/server/server.h`

```cpp
const static int CLUSTER_SIZE = 3;        // Replicas per shard
const static int MAJORITY = 2;             // Quorum size
const static int RPC_TIMEOUT_MS = 10;      // RPC timeout
const static int RETRY_TIMEOUT_MS = 10;    // Retry delay
const static int TPC_LOCK_TIMEOUT_MS = 5000;  // Transaction lock timeout
```

### Workload Format

**CSV Format** for `transactions.csv`:

```csv
source,destination,amount,is_cross_shard,leader_shard
1,2,100,false,0
5,8,50,true,1
...
```

---

## Dependencies

### External Libraries

| Library | Purpose | Version |
|---------|---------|---------|
| **gRPC** | RPC framework for distributed communication | 1.50+ |
| **Protocol Buffers** | Data serialization format | 3.20+ |
| **LevelDB** | Key-value database for persistence | 1.23+ |
| **spdlog** | Logging library (included) | 1.11+ |
| **ABSL** | Google's C++ utilities | Latest |

### Internal Dependencies

- **spdlog**: Bundled in `spdlog/` directory
- **leveldb**: Bundled in `leveldb/` directory

---

## Project Structure

```
MultiPaxosDB-Sharded-Transaction-Store/
├── CMakeLists.txt              # Top-level build configuration
├── common.cmake                # Shared CMake macros
├── README.md                   # This file
├── TODO.md                     # Development roadmap
│
├── src/
│   ├── constants.h             # Configuration constants
│   ├── driver.cc               # Client main entry point
│   │
│   ├── client/                 # Client implementation
│   │   ├── client.h
│   │   ├── client.cc
│   │   └── CMakeLists.txt
│   │
│   ├── server/                 # Server implementation
│   │   ├── server.h            # Main server class
│   │   ├── server.cc
│   │   ├── in_call.h           # Incoming RPC handler
│   │   ├── in_call.cc
│   │   ├── out_call.h          # Outgoing RPC tracker
│   │   ├── out_call.cc
│   │   ├── wal.h               # Write-Ahead Log
│   │   ├── wal.cc
│   │   └── CMakeLists.txt
│   │
│   ├── proto/                  # Protocol definitions
│   │   └── tpc.proto           # gRPC service and messages
│   │
│   ├── types/                  # Data type definitions
│   │   └── types.h
│   │
│   └── utils/                  # Utility functions
│       ├── commands_parser.h   # CLI command parsing
│       ├── commands_parser.cc
│       ├── csv_reader.h        # Transaction workload reader
│       ├── csv_reader.cc
│       ├── utils.h
│       ├── utils.cc
│       └── CMakeLists.txt
│
├── leveldb/                    # LevelDB library (submodule)
├── spdlog/                     # Logging library (submodule)
├── test/                       # Test files and benchmarks
│   ├── test.csv                # Sample workload
│   ├── benchmark.csv
│   ├── run_benchmark.sh
│   └── tpc_pb2.py             # Python protobuf bindings
│
└── build/                      # Build artifacts (generated)
```

---

## Performance Characteristics

### Measured Metrics

The system tracks:

- **Per-transaction latency**: Time from client send to response
- **Intra-shard latency**: Latency for single-shard transactions
- **Cross-shard latency**: Latency for multi-shard transactions
- **Throughput**: Transactions per second
- **Wall-clock time**: Total execution time

### Expected Performance

*Depends on*:
- Number of concurrent transactions
- Intra-shard vs cross-shard transaction ratio
- Server hardware and network latency
- Paxos proposal collision rate

---

## Known Limitations

1. **Synchronous 2PC**: Cross-shard transactions block waiting for all shards
2. **No Byzantine Tolerance**: Assumes all servers are honest
3. **Single Leader per Shard**: Only leader proposes; followers are read-only for proposals
4. **Fixed Cluster Size**: Cannot dynamically add/remove replicas
5. **No Transaction Isolation Levels**: Always runs at serializable level

---

## Development Roadmap

See `TODO.md` for planned improvements and known issues.

---

## License

See LICENSE file for details.

---

## Contact & Support

For questions about the architecture or implementation, refer to the inline code documentation in each source file.

---

## References

### Consensus Algorithms

- **Paxos**: Lamport, L. (1998). "The Part-Time Parliament"
- **Multi-Paxos**: Chandra, T., et al. "Paxos made practical"
- **Two-Phase Commit**: Mohan, C., et al. (1986)

### Related Systems

- **Google Spanner**: Distributed SQL database with Paxos
- **Etcd**: Distributed configuration with Raft (similar to Paxos)
- **CockroachDB**: Distributed relational DB with consensus

---

**Last Updated**: March 2026
