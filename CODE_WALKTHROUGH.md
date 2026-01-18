# Code Walkthrough: Understanding Key Functions

This document walks through specific code sections with detailed explanations.

## 1. Starting a Broker (`cmd/main.go`)

```go
func main() {
    // Parse command-line arguments
    nodeID := flag.String("id", "", "Node ID")
    grpcAddr := flag.String("grpc_addr", "127.0.0.1:9092", "Address for gRPC server")
    raftAddr := flag.String("raft_addr", "127.0.0.1:19092", "Address for Raft server")
    joinAddr := flag.String("join_addr", "", "Address to join an existing Raft cluster")
    flag.Parse()
```

**Explanation:**
- `flag.String()` returns a pointer to a string
- First arg: flag name (`-id`, `-grpc_addr`, etc.)
- Second arg: default value
- Third arg: help text
- `flag.Parse()` reads actual command-line args

```go
    // Create data directory for this node
    dataDir := filepath.Join(*dataDirRoot, *nodeID)
    if err := os.MkdirAll(dataDir, 0755); err != nil {
        log.Fatalf("failed to create data dir: %v", err)
    }
```

**Explanation:**
- `*dataDirRoot` dereferences the pointer
- `filepath.Join()` builds paths correctly (handles `/` vs `\`)
- `os.MkdirAll()` creates directory and parents
- `0755` = permissions (rwxr-xr-x)
- `log.Fatalf()` prints and exits

```go
    // Start gRPC server
    lis, err := net.Listen("tcp", *grpcAddr)
    grpcServer := grpc.NewServer()
    srv, err := broker.NewServer(dataDir)
    api.RegisterKafkaServer(grpcServer, srv)
    go func() {
        if err := grpcServer.Serve(lis); err != nil {
            log.Fatalf("failed to serve gRPC: %v", err)
        }
    }()
```

**Explanation:**
- `net.Listen()` creates a TCP listener
- `grpc.NewServer()` creates gRPC server instance
- `broker.NewServer()` creates our custom server
- `api.RegisterKafkaServer()` registers our implementation
- `go func()` starts server in background goroutine
- Server runs forever (blocks on `Serve()`)

---

## 2. Writing to Commit Log (`storage/commitlog.go`)

```go
func (c *CommitLog) Append(data []byte) (offset int64, err error) {
    c.mu.Lock()
    defer c.mu.Unlock()  // Always unlock, even if function panics
    
    pos := c.size  // Current position = current size
    
    // Write 8-byte length prefix
    lenBuf := make([]byte, lenWidth)  // lenWidth = 8
    binary.BigEndian.PutUint64(lenBuf, uint64(len(data)))
    if _, err := c.file.Write(lenBuf); err != nil {
        return 0, fmt.Errorf("failed to write record length: %w", err)
    }
    
    // Write actual data
    if _, err := c.file.Write(data); err != nil {
        return 0, fmt.Errorf("failed to write record data: %w", err)
    }
    
    // Update size
    c.size += int64(lenWidth + len(data))
    return pos, nil
}
```

**Explanation:**
- `c.mu.Lock()`: Acquire write lock (blocks other readers/writers)
- `defer`: Execute on function exit (even if error/panic)
- `make([]byte, 8)`: Allocate 8-byte slice
- `binary.BigEndian`: Network byte order (portable across machines)
- `PutUint64()`: Convert int to bytes
- `c.file.Write()`: Write to file (append mode)
- Return position as offset

**File Layout:**
```
Offset 0:   [8 bytes: length=10][10 bytes: "hello"]
Offset 18:  [8 bytes: length=5][5 bytes: "world"]
```

---

## 3. Reading from Commit Log (`storage/commitlog.go`)

```go
func (c *CommitLog) Read(offset int64) ([]byte, int64, error) {
    c.mu.RLock()  // Read lock (allows other readers)
    defer c.mu.RUnlock()
    
    if offset >= c.size {
        return nil, 0, fmt.Errorf("offset out of bounds")
    }
    
    // Read length prefix
    lenBuf := make([]byte, lenWidth)
    if _, err := c.file.ReadAt(lenBuf, offset); err != nil {
        return nil, 0, fmt.Errorf("failed to read record length: %w", err)
    }
    
    recordLen := binary.BigEndian.Uint64(lenBuf)
    
    // Read data
    data := make([]byte, recordLen)
    if _, err := c.file.ReadAt(data, offset+lenWidth); err != nil {
        return nil, 0, fmt.Errorf("failed to read record data: %w", err)
    }
    
    nextOffset := offset + int64(lenWidth) + int64(recordLen)
    return data, nextOffset, nil
}
```

**Explanation:**
- `RLock()`: Read lock (allows concurrent readers)
- `ReadAt()`: Read at specific file position (not sequential)
- `offset+lenWidth`: Skip length prefix to read data
- Returns data + next offset (for sequential reading)

---

## 4. Idempotent Append (`storage/commitlog.go`)

```go
func (c *CommitLog) AppendIdempotent(producerID uint64, sequenceNumber int64, data []byte) (int64, error) {
    c.mu.Lock()
    defer c.mu.Unlock()
    
    // Check if we've seen this sequence number before
    lastSeq, ok := c.state.ProducerLastSequence[producerID]
    if ok && sequenceNumber <= lastSeq {
        fmt.Println("Duplicate was skipped!")
        return -1, nil  // Already processed, skip
    }
    
    // Normal append...
    pos := c.size
    // ... write logic ...
    
    // Update state (done in FSM, but shown here for clarity)
    c.state.ProducerLastSequence[producerID] = sequenceNumber
    return pos, nil
}
```

**Explanation:**
- **Idempotency**: Same operation multiple times = same result
- **Problem**: Network retry might send same message twice
- **Solution**: Track (producerID, sequenceNumber) pairs
- If sequenceNumber <= last seen, it's a duplicate
- Return -1 to indicate "already processed"

**Example:**
```
Producer sends: (producerID=123, seq=1, "hello")
Producer retries: (producerID=123, seq=1, "hello")  // Duplicate!
Log: Skip duplicate, return -1
```

---

## 5. Producing a Message (`broker/main.go`)

```go
func (s *server) Produce(ctx context.Context, req *api.ProduceRequest) (*api.ProduceResponse, error) {
    // Check if this node is the Raft leader
    if s.raft.State() != raft.Leader {
        _, leaderID := s.raft.LeaderWithID()
        s.metadataMu.RLock()
        leaderMeta, ok := s.metadata[string(leaderID)]
        s.metadataMu.RUnlock()
        if !ok {
            return nil, fmt.Errorf("leader gRPC address not found in metadata")
        }
        return &api.ProduceResponse{
            ErrorCode:  api.ErrorCode_NOT_LEADER,
            LeaderAddr: leaderMeta.GRPCAddr,  // Tell client where to go
        }, nil
    }
```

**Explanation:**
- **Leader check**: Only leader accepts writes (Raft requirement)
- **Redirect**: If not leader, return leader's address
- **Client retry**: Client will automatically retry with leader

```go
    // Create Raft command
    payload := cluster.ProduceCommandPayload{
        Topic:          req.Topic,
        Partition:      req.Partition,
        Value:          req.Value,
        ProducerID:     req.ProducerId,
        SequenceNumber: req.SequenceNumber,
    }
    payloadBytes, err := json.Marshal(payload)
    cmd := cluster.Command{
        Type:    cluster.ProduceCommand,
        Payload: payloadBytes,
    }
    cmdBytes, err := json.Marshal(cmd)
```

**Explanation:**
- **Command pattern**: Wrap operation in a command struct
- **JSON marshaling**: Convert Go struct to JSON bytes
- **Why JSON?**: Raft needs bytes, JSON is human-readable

```go
    // Apply to Raft (replicates to cluster)
    applyFuture := s.raft.Apply(cmdBytes, 5*time.Second)
    
    if req.Ack == api.AckLevel_NONE {
        // Fire-and-forget: return immediately
        return &api.ProduceResponse{ErrorCode: api.ErrorCode_OK}, nil
    }
    
    // Wait for quorum (acks=ALL)
    if err := applyFuture.Error(); err != nil {
        return nil, fmt.Errorf("failed to apply raft command: %w", err)
    }
    
    response, ok := applyFuture.Response().(cluster.ApplyResponse)
    if !ok {
        return nil, fmt.Errorf("unexpected FSM response type")
    }
    
    return &api.ProduceResponse{Offset: response.Offset, ErrorCode: api.ErrorCode_OK}, nil
}
```

**Explanation:**
- `raft.Apply()`: Async operation, returns Future
- **Ack levels**:
  - `NONE`: Don't wait, return immediately
  - `ALL`: Wait for quorum (majority of nodes)
- `applyFuture.Error()`: Blocks until complete or timeout
- `applyFuture.Response()`: Get result from FSM
- Type assertion: `.(cluster.ApplyResponse)` converts interface{} to specific type

---

## 6. FSM Applying Commands (`cluster/fsm.go`)

```go
func (f *fsm) Apply(logEntry *raft.Log) interface{} {
    var cmd Command
    if err := json.Unmarshal(logEntry.Data, &cmd); err != nil {
        panic(fmt.Sprintf("failed to unmarshal command: %s", err.Error()))
    }
    
    switch cmd.Type {
    case ProduceCommand:
        var payload ProduceCommandPayload
        if err := json.Unmarshal(cmd.Payload, &payload); err != nil {
            panic(fmt.Sprintf("failed to unmarshal produce payload: %s", err))
        }
        
        // Get or create the commit log for this topic-partition
        commitLog, err := f.state.GetOrCreateLog(payload.Topic, payload.Partition)
        if err != nil {
            panic(fmt.Sprintf("failed to get or create log: %s", err))
        }
        
        // Check if already applied (idempotency for Raft log replay)
        if logEntry.Index <= commitLog.GetLastAppliedIndex() {
            log.Printf("Skipping already applied Raft log index %d", logEntry.Index)
            return ApplyResponse{Offset: -1}
        }
        
        // Append to commit log
        offset, err := commitLog.AppendIdempotent(
            payload.ProducerID, 
            payload.SequenceNumber, 
            payload.Value,
        )
        if err != nil {
            panic(fmt.Sprintf("failed to append: %s", err))
        }
        
        // Update state
        err = commitLog.SetCommitLogState(
            logEntry.Index, 
            payload.ProducerID, 
            payload.SequenceNumber,
        )
        return ApplyResponse{Offset: offset}
    }
    // ... other command types ...
}
```

**Explanation:**
- **Called by Raft**: Automatically called when log entry is committed
- **Deterministic**: Same input always produces same output
- **Panic on error**: FSM must be deterministic, errors are fatal
- **Idempotency check**: Prevents replaying same Raft log entry
- **State update**: Track last applied index to prevent duplicates

**Why panic?**
- FSM errors mean data corruption or bug
- Better to crash than corrupt data
- Raft will handle node failure

---

## 7. Consumer Join Group (`client/main.go`)

```go
func (c *Consumer) joinAndSync() error {
    // Phase 1: JoinGroup
    joinResp, err := c.client.JoinGroup(context.Background(), &api.JoinGroupRequest{
        GroupId:    c.GroupID,
        ConsumerId: c.ConsumerID,
        Topic:      c.Topic,
    })
    if err != nil {
        return fmt.Errorf("JoinGroup failed: %w", err)
    }
```

**Explanation:**
- **JoinGroup**: "I want to join this consumer group"
- Broker responds with:
  - `is_leader`: Is this consumer the group leader?
  - `members`: All consumers in the group
  - `partitions`: All partitions for the topic

```go
    // Phase 2: SyncGroup
    var assignments map[string]*api.PartitionAssignment
    if joinResp.IsLeader {
        log.Println("Elected as group leader. Assigning partitions.")
        assignments = c.assignPartitions(joinResp.Members, joinResp.Partitions)
    }
    
    syncResp, err := c.client.SyncGroup(context.Background(), &api.SyncGroupRequest{
        GroupId:     c.GroupID,
        ConsumerId:  c.ConsumerID,
        Assignments: assignments,  // Leader sends assignments, followers send nil
    })
    if err != nil {
        return fmt.Errorf("SyncGroup failed: %w", err)
    }
    
    c.partitions = syncResp.Assignment.Partitions
    log.Printf("Successfully joined group. Assigned partitions: %v", c.partitions)
    return nil
}
```

**Explanation:**
- **SyncGroup**: Get partition assignments
- **Leader**: Calculates and sends assignments
- **Followers**: Send empty assignments, receive their assignment
- **Result**: Each consumer knows which partitions to consume

**Assignment Example:**
```
Partitions: [0, 1, 2, 3]
Consumers: [A, B]

Leader calculates:
  A -> [0, 1]
  B -> [2, 3]
```

---

## 8. Consumer Main Loop (`client/main.go`)

```go
func (c *Consumer) Run() {
    for {  // Infinite loop (rebalance loop)
        // Connect to broker
        err := c.connectToCoordinator()
        if err != nil {
            log.Printf("Failed to connect, retrying in 5s: %v", err)
            time.Sleep(5 * time.Second)
            continue
        }
        
        // Join group and get assignment
        err = c.joinAndSync()
        if err != nil {
            log.Printf("Failed to join/sync, will retry: %v", err)
            c.disconnect()
            time.Sleep(2 * time.Second)
            continue
        }
        
        // Create context for cancellation
        ctx, cancel := context.WithCancel(context.Background())
        heartbeatDone := make(chan struct{})
        
        // Start heartbeat loop in background
        go c.heartbeatLoop(ctx, cancel, heartbeatDone)
        
        // Start consuming (blocks until rebalance)
        c.consumeLoop(ctx)
        
        // Rebalance triggered: cleanup
        cancel()                    // Signal heartbeat to stop
        <-heartbeatDone            // Wait for heartbeat goroutine to exit
        c.disconnect()             // Close connection
        log.Println("Rebalance triggered, re-joining group...")
    }
}
```

**Explanation:**
- **Infinite loop**: Handles rebalances automatically
- **Context**: Used for cancellation (when rebalance happens)
- **Goroutine**: Heartbeat runs concurrently
- **Blocking**: `consumeLoop()` blocks until context cancelled
- **Cleanup**: Wait for goroutines before disconnecting

**Flow:**
1. Connect → Join → Consume (happy path)
2. Rebalance detected → Cancel context
3. `consumeLoop()` exits → Cleanup → Loop restarts

---

## 9. Heartbeat Loop (`client/main.go`)

```go
func (c *Consumer) heartbeatLoop(ctx context.Context, cancel context.CancelFunc, done chan<- struct{}) {
    defer close(done)  // Signal completion when function exits
    ticker := time.NewTicker(2 * time.Second)
    defer ticker.Stop()
    
    for {
        select {
        case <-ctx.Done():  // Context cancelled (rebalance)
            return
        case <-ticker.C:  // Every 2 seconds
            resp, err := c.client.Heartbeat(ctx, &api.HeartbeatRequest{
                GroupId:    c.GroupID,
                ConsumerId: c.ConsumerID,
            })
            if err != nil || resp.ErrorCode == api.ErrorCode_REBALANCE_IN_PROGRESS {
                log.Println("Heartbeat failed or rebalance triggered. Stopping loops.")
                cancel()  // Signal consume loop to stop
                return
            }
        }
    }
}
```

**Explanation:**
- **Ticker**: Fires every 2 seconds
- **Select**: Non-blocking channel operations
- **Two cases**:
  1. `ctx.Done()`: Rebalance triggered, exit
  2. `ticker.C`: Time to send heartbeat
- **Cancel on error**: If heartbeat fails, trigger rebalance
- **Channel signaling**: `done` channel signals completion to main loop

**Go-specific:**
- `select`: Like switch, but for channels
- `<-ctx.Done()`: Receive from channel (blocks until cancelled)
- `defer close(done)`: Always close channel on exit

---

## 10. Consume Loop (`client/main.go`)

```go
func (c *Consumer) consumeLoop(ctx context.Context) {
    if len(c.partitions) == 0 {
        log.Println("No partitions assigned. Waiting for next rebalance.")
        <-ctx.Done()  // Wait until cancelled
        return
    }
    
    var wg sync.WaitGroup
    for _, p := range c.partitions {
        wg.Add(1)
        go c.consumePartition(ctx, p, &wg)
    }
    wg.Wait()  // Wait for all partition workers to finish
}
```

**Explanation:**
- **WaitGroup**: Counts active goroutines
- **Goroutine per partition**: Consume partitions concurrently
- **Wait**: Blocks until all goroutines finish (on cancellation)

```go
func (c *Consumer) consumePartition(ctx context.Context, p uint32, wg *sync.WaitGroup) {
    defer wg.Done()  // Signal completion
    
    // Fetch last committed offset
    fetchResp, err := c.client.FetchOffset(ctx, &api.FetchOffsetRequest{
        ConsumerGroupId: c.GroupID, 
        Topic: c.Topic, 
        Partition: p,
    })
    offset := fetchResp.Offset
    
    for {
        select {
        case <-ctx.Done():  // Rebalance triggered
            log.Printf("Stopping consumption for partition %d.", p)
            return
        default:
            // Consume message
            resp, err := c.client.Consume(ctx, &api.ConsumeRequest{
                Topic: c.Topic, 
                Partition: p, 
                Offset: offset,
            })
            if err != nil {
                // Handle errors (not found, out of bounds, etc.)
                continue
            }
            
            log.Printf("[Partition %d] Consumed: %s", p, string(resp.Record.Value))
            offset = resp.Record.Offset  // Update offset
            
            // Commit offset
            _, err = c.client.CommitOffset(ctx, &api.CommitOffsetRequest{
                ConsumerGroupId: c.GroupID, 
                Topic: c.Topic, 
                Partition: p, 
                Offset: offset,
            })
        }
    }
}
```

**Explanation:**
- **Offset tracking**: Consumer tracks its position
- **Fetch offset**: Resume from last committed position
- **Consume loop**: 
  - Read message at current offset
  - Process message
  - Commit new offset
- **Error handling**: Retry on transient errors
- **Context check**: Exit cleanly on rebalance

**Pattern:**
```
FetchOffset → Consume → Process → CommitOffset → Consume → ...
```

---

## Key Takeaways

1. **Raft ensures consistency**: All nodes see same operations in same order
2. **Leader handles writes**: Only leader accepts Produce requests
3. **FSM applies deterministically**: Same Raft log = same result on all nodes
4. **Idempotency prevents duplicates**: Producer ID + sequence number
5. **Consumer groups balance load**: Partitions distributed across consumers
6. **Heartbeats detect failures**: Missing heartbeat triggers rebalance
7. **Goroutines enable concurrency**: Multiple partitions consumed simultaneously
8. **Context enables cancellation**: Clean shutdown on rebalance

---

## Practice Exercises

1. **Add logging**: Add `log.Printf()` statements to trace execution
2. **Modify assignment**: Change `assignPartitions()` to use different strategy
3. **Add metrics**: Track number of messages produced/consumed
4. **Handle errors**: Improve error handling in consume loop
5. **Add tests**: Write unit tests for `CommitLog` methods
