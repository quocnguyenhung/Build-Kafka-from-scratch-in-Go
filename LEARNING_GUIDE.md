# Go-Kafka Learning Guide

Welcome! This guide will help you understand this Kafka-like distributed message queue system step by step, especially if you're new to Go.

## Table of Contents
1. [Project Overview](#project-overview)
2. [Go Language Basics You'll Need](#go-language-basics-youll-need)
3. [Architecture Overview](#architecture-overview)
4. [Component Deep Dive](#component-deep-dive)
5. [Data Flow Examples](#data-flow-examples)

---

## Project Overview

**What is this?** A simplified implementation of Apache Kafka - a distributed message queue system.

**Key Concepts:**
- **Topics**: Categories for messages (e.g., "user-events", "logs")
- **Partitions**: Subdivisions of topics for parallelism
- **Producers**: Applications that send messages
- **Consumers**: Applications that read messages
- **Brokers**: Servers that store and serve messages
- **Consumer Groups**: Multiple consumers working together to process messages

**Why distributed?** For fault tolerance and scalability. If one server crashes, others can take over.

---

## Go Language Basics You'll Need

### 1. **Package Declaration**
```go
package main  // Every Go file starts with a package declaration
```
- `package main` = executable program
- Other packages = reusable libraries

### 2. **Imports**
```go
import (
    "fmt"           // Standard library
    "Go-Kafka/api"  // Your project's package
    "sync"          // Synchronization primitives
)
```

### 3. **Variables & Types**
```go
var x int = 5           // Explicit type
y := 10                 // Type inferred (short declaration)
var mu sync.Mutex       // Mutex for thread safety
```

### 4. **Structs (Like Classes)**
```go
type Server struct {
    dataDir string
    logs    map[string]*CommitLog
    mu      sync.RWMutex  // Read-write mutex
}
```

### 5. **Methods (Functions on Types)**
```go
func (s *Server) Produce(ctx context.Context, req *api.ProduceRequest) {
    // s is the receiver (like "this" or "self")
}
```

### 6. **Pointers**
```go
s := &Server{}  // & = address of (pointer)
s.Produce(...)  // Use pointer to call methods
```

### 7. **Goroutines (Lightweight Threads)**
```go
go func() {
    // This runs concurrently
}()
```

### 8. **Channels (Communication Between Goroutines)**
```go
ch := make(chan int)
ch <- 5        // Send
x := <-ch      // Receive
```

### 9. **Interfaces (Contracts)**
```go
type Reader interface {
    Read() []byte
}
```

### 10. **Error Handling**
```go
if err != nil {
    return fmt.Errorf("failed: %w", err)  // %w wraps the error
}
```

---

## Architecture Overview

```
┌─────────────┐
│   Client    │  (Producer/Consumer)
└──────┬──────┘
       │ gRPC
       ▼
┌─────────────┐
│   Broker    │  (Server Node)
│  ┌────────┐ │
│  │  Raft  │ │  (Consensus Algorithm)
│  └────┬───┘ │
│       │     │
│  ┌────▼───┐ │
│  │  FSM   │ │  (Finite State Machine)
│  └────┬───┘ │
│       │     │
│  ┌────▼───┐ │
│  │CommitLog│ │  (Disk Storage)
│  └────────┘ │
└─────────────┘
```

**Three-Layer Architecture:**

1. **Client Layer** (`client/main.go`)
   - CLI tool for producing/consuming messages
   - Handles retries, leader discovery

2. **Broker Layer** (`broker/main.go`)
   - gRPC server handling client requests
   - Manages topics, partitions, consumer groups
   - Coordinates with Raft for consensus

3. **Storage Layer** (`storage/commitlog.go`)
   - Append-only log files on disk
   - Each partition = one log file

---

## Component Deep Dive

### 1. Entry Point: `cmd/main.go`

**What it does:** Starts a broker node.

**Key Go concepts:**
- `flag` package: Command-line argument parsing
- `net.Listen`: Network server setup
- `grpc.NewServer`: gRPC server creation

**Flow:**
1. Parse command-line flags (node ID, addresses)
2. Create data directory
3. Start gRPC server (for clients)
4. Setup Raft (for cluster consensus)
5. Bootstrap or join cluster
6. Run forever (`select {}` blocks)

### 2. Storage: `storage/commitlog.go`

**What it does:** Implements an append-only log file.

**Key concepts:**
- **Append-only**: Messages are never modified, only added
- **Offset**: Position in the log (like an array index)
- **Idempotency**: Prevents duplicate messages using producer ID + sequence number

**File Format:**
```
[8 bytes: length][data bytes][8 bytes: length][data bytes]...
```

**Important methods:**
- `Append()`: Write a message to the end
- `Read(offset)`: Read a message at a specific position
- `AppendIdempotent()`: Write with duplicate detection

**Go-specific:**
- `sync.RWMutex`: Allows multiple readers OR one writer
- `binary.BigEndian`: Network byte order (portability)
- `os.OpenFile` with `O_APPEND`: Append-only mode

### 3. Consensus: `cluster/fsm.go`

**What it does:** Applies Raft log entries to actual data.

**Raft Overview:**
- Distributed consensus algorithm
- Ensures all nodes agree on the same sequence of operations
- One leader handles writes, replicates to followers

**FSM (Finite State Machine):**
- Takes commands from Raft log
- Applies them to commit logs
- Must be deterministic (same input = same output)

**Command Types:**
1. `ProduceCommand`: Write a message
2. `UpdateMetadataCommand`: Update node addresses
3. `CreateTopicCommand`: Create a new topic

**Go-specific:**
- `interface{}`: Empty interface (like `Object` in Java)
- Panic on errors (because FSM must be deterministic)

### 4. Broker: `broker/main.go`

**What it does:** Main server logic handling all client requests.

**Key Components:**

#### a) **Server Struct**
```go
type server struct {
    logs      map[string]*CommitLog  // topic-partition -> log
    offsets   map[string]int64       // consumer group offsets
    metadata  map[string]NodeMetadata // node addresses
    raft      *raft.Raft             // Raft instance
    consumerGroups map[string]*ConsumerGroup
}
```

#### b) **Produce Handler**
**Flow:**
1. Check if this node is the Raft leader
2. If not, return leader address (client retries)
3. Create a Raft command
4. Apply to Raft (replicates to cluster)
5. Wait for quorum (if `acks=all`)
6. Return offset to client

**Go-specific:**
- `context.Context`: Request cancellation/timeout
- `raft.Apply()`: Returns a Future (async operation)
- `applyFuture.Response()`: Get result after completion

#### c) **Consume Handler**
**Flow:**
1. Get commit log for topic-partition
2. Read message at requested offset
3. Return message + next offset

#### d) **Consumer Group Management**
**Two-phase protocol:**

**Phase 1: JoinGroup**
- Consumer says "I want to join group X"
- Broker elects a leader consumer
- Returns all members and partitions

**Phase 2: SyncGroup**
- Leader consumer calculates partition assignments
- Sends assignments to broker
- Broker distributes assignments to all consumers

**Heartbeating:**
- Consumers send periodic heartbeats
- If heartbeat stops, broker triggers rebalance

### 5. Client: `client/main.go`

**What it does:** CLI tool for interacting with the cluster.

**Three Commands:**

#### a) **create-topic**
- Simple: Send gRPC request to broker
- Broker replicates via Raft

#### b) **produce**
**Features:**
- **Idempotency**: Producer ID + sequence number
- **Leader discovery**: Retries with new leader if redirected
- **Ack levels**: `none` (fire-and-forget) or `all` (wait for quorum)

**Go-specific:**
- `rand.Int()`: Cryptographically secure random number
- Retry loop with exponential backoff (simplified)

#### c) **consume**
**Complex state machine:**

1. **Connect**: Try brokers until one works
2. **Join Group**: 
   - Send `JoinGroup` request
   - If leader, calculate assignments
   - Send `SyncGroup` with assignments
3. **Heartbeat Loop**: Background goroutine sending heartbeats
4. **Consume Loop**: 
   - For each assigned partition, start a goroutine
   - Fetch last offset
   - Loop: consume → process → commit offset
5. **Rebalance**: If heartbeat fails, restart from step 2

**Go-specific:**
- `context.Context` with cancellation
- `sync.WaitGroup`: Wait for goroutines to finish
- `select` statement: Non-blocking channel operations
- Goroutines for concurrent partition consumption

---

## Data Flow Examples

### Example 1: Producing a Message

```
Client                    Broker (Leader)          Raft              FSM              CommitLog
  │                           │                     │                 │                  │
  │── Produce(gRPC) ─────────>│                     │                 │                  │
  │                           │── Apply(command) ───>│                 │                  │
  │                           │                     │── Replicate ────┼──────────────────┼──> Follower 1
  │                           │                     │── Replicate ────┼──────────────────┼──> Follower 2
  │                           │                     │── Committed ────>│                  │
  │                           │                     │                 │── Append() ───────>│
  │                           │<── Response(offset) ─│                 │                  │
  │<── Response(offset) ──────│                     │                 │                  │
```

**Key Points:**
- Only leader accepts writes
- Raft ensures replication
- FSM applies to all nodes deterministically

### Example 2: Consuming Messages

```
Consumer                 Broker                  CommitLog
  │                        │                        │
  │── FetchOffset ────────>│                        │
  │<── offset=100 ─────────│                        │
  │                        │                        │
  │── Consume(offset=100)─>│── Read(offset=100) ───>│
  │                        │<── data ───────────────│
  │<── Record ─────────────│                        │
  │                        │                        │
  │── CommitOffset(101) ──>│                        │
  │                        │                        │
```

**Key Points:**
- Consumer tracks its own position (offset)
- Can restart and resume from last committed offset
- Multiple consumers can read same partition (different groups)

### Example 3: Consumer Group Rebalancing

```
Consumer A              Consumer B              Broker
  │                       │                       │
  │── JoinGroup ──────────┼──────────────────────>│
  │                       │                       │
  │<── is_leader=true ────┼<── is_leader=false ───│
  │                       │                       │
  │── SyncGroup(assignments) ────────────────────>│
  │                       │                       │
  │<── assignment=[0,1] ──┼<── assignment=[2,3] ──│
  │                       │                       │
  │── Consume partition 0 │── Consume partition 2 │
  │── Consume partition 1 │── Consume partition 3 │
```

**Key Points:**
- One consumer elected as leader
- Leader calculates partition assignments
- Each consumer gets non-overlapping partitions

---

## Key Go Patterns You'll See

### 1. **Mutex for Thread Safety**
```go
s.mu.Lock()
defer s.mu.Unlock()  // Always unlocks, even on panic
// ... critical section
```

### 2. **Context for Cancellation**
```go
ctx, cancel := context.WithCancel(context.Background())
go func() {
    select {
    case <-ctx.Done():  // Cancelled
        return
    }
}()
cancel()  // Signal to stop
```

### 3. **Error Wrapping**
```go
if err != nil {
    return fmt.Errorf("failed to produce: %w", err)
}
```

### 4. **Interface Segregation**
```go
type StateManager interface {
    GetOrCreateLog(...)
    UpdateMetadata(...)
}
```

### 5. **Goroutine Coordination**
```go
var wg sync.WaitGroup
for _, partition := range partitions {
    wg.Add(1)
    go func(p uint32) {
        defer wg.Done()
        // ... work
    }(partition)
}
wg.Wait()  // Wait for all to finish
```

---

## Next Steps

1. **Run the system:**
   - Start 3 brokers (see README)
   - Create a topic
   - Produce messages
   - Consume messages

2. **Read the code in this order:**
   - `cmd/main.go` (entry point)
   - `storage/commitlog.go` (simplest component)
   - `cluster/fsm.go` (Raft integration)
   - `broker/main.go` (main logic)
   - `client/main.go` (client implementation)

3. **Experiment:**
   - Add logging to trace execution
   - Kill a leader and watch failover
   - Add multiple consumers to a group

4. **Learn more:**
   - Raft algorithm (https://raft.github.io/)
   - gRPC (https://grpc.io/)
   - Go concurrency (goroutines, channels)

---

## Common Go Gotchas

1. **Slices are references**: Modifying a slice modifies the original
2. **Zero values**: Uninitialized variables have zero values (0, "", nil)
3. **No exceptions**: Errors are returned explicitly
4. **Goroutine leaks**: Always have a way to stop goroutines
5. **Race conditions**: Use mutexes or channels for shared state

---

Happy learning! 🚀
