# Go Quick Reference for This Project

A cheat sheet for Go syntax you'll encounter in this codebase.

## Basic Syntax

### Variables
```go
var x int = 5           // Explicit type
y := 10                 // Type inferred (most common)
var name string         // Zero value: ""
var count int           // Zero value: 0
var ptr *int            // Zero value: nil
```

### Pointers
```go
x := 5
p := &x                 // Address of x
*p = 10                 // Dereference: x is now 10
```

### Structs
```go
type Person struct {
    Name string
    Age  int
}

p := Person{Name: "Alice", Age: 30}
p.Name = "Bob"          // Access field
```

### Methods
```go
func (p *Person) SayHello() {
    fmt.Println("Hello,", p.Name)
}

p.SayHello()            // Call method
```

### Slices (Dynamic Arrays)
```go
arr := []int{1, 2, 3}   // Slice literal
arr = append(arr, 4)   // Add element
len(arr)                // Length
arr[0]                  // Access element
```

### Maps (Dictionaries)
```go
m := make(map[string]int)
m["key"] = 42           // Set
val := m["key"]         // Get
val, ok := m["key"]     // Get with existence check
delete(m, "key")        // Delete
```

### Error Handling
```go
result, err := someFunction()
if err != nil {
    return fmt.Errorf("failed: %w", err)  // Wrap error
}
// Use result...
```

### Defer (Cleanup)
```go
file, err := os.Open("file.txt")
if err != nil {
    return err
}
defer file.Close()      // Always closes, even on panic
// Use file...
```

## Concurrency

### Goroutines (Lightweight Threads)
```go
go func() {
    // Runs concurrently
    fmt.Println("Hello from goroutine")
}()

// Named function
go myFunction()
```

### Channels (Communication)
```go
ch := make(chan int)    // Unbuffered channel
ch := make(chan int, 10) // Buffered channel (size 10)

ch <- 5                 // Send
x := <-ch               // Receive (blocks)
x, ok := <-ch           // Receive with closed check
close(ch)               // Close channel
```

### Select (Non-blocking Channel Operations)
```go
select {
case msg := <-ch1:
    // Received from ch1
case msg := <-ch2:
    // Received from ch2
case <-time.After(5 * time.Second):
    // Timeout
default:
    // Non-blocking: do something else
}
```

### Sync Primitives

#### Mutex (Mutual Exclusion)
```go
var mu sync.Mutex
mu.Lock()
// Critical section
defer mu.Unlock()
```

#### RWMutex (Read-Write Lock)
```go
var mu sync.RWMutex
mu.RLock()              // Multiple readers allowed
// Read operations
defer mu.RUnlock()

mu.Lock()               // Exclusive write lock
// Write operations
defer mu.Unlock()
```

#### WaitGroup (Wait for Goroutines)
```go
var wg sync.WaitGroup
wg.Add(1)               // Increment counter
go func() {
    defer wg.Done()     // Decrement counter
    // Work...
}()
wg.Wait()               // Wait for counter to reach 0
```

## Context (Cancellation & Timeouts)

```go
// Create context
ctx := context.Background()                    // Root context
ctx, cancel := context.WithCancel(ctx)         // Cancellable
ctx, cancel := context.WithTimeout(ctx, 5*time.Second)  // With timeout

// Check cancellation
select {
case <-ctx.Done():
    // Context cancelled or timed out
    return
default:
    // Continue...
}

// Cancel
cancel()  // Signals ctx.Done()
```

## Common Patterns in This Project

### 1. Struct with Methods
```go
type Server struct {
    dataDir string
    logs    map[string]*CommitLog
    mu      sync.RWMutex
}

func NewServer(dataDir string) (*Server, error) {
    return &Server{
        dataDir: dataDir,
        logs:    make(map[string]*CommitLog),
    }, nil
}

func (s *Server) Produce(ctx context.Context, req *Request) (*Response, error) {
    // Implementation
}
```

### 2. Interface
```go
type Reader interface {
    Read() ([]byte, error)
}

func UseReader(r Reader) {
    data, err := r.Read()
    // ...
}
```

### 3. Error Wrapping
```go
if err != nil {
    return fmt.Errorf("failed to produce: %w", err)
}
```

### 4. JSON Marshaling
```go
type Payload struct {
    Topic string
    Value []byte
}

data, err := json.Marshal(payload)  // Struct → JSON bytes
var p Payload
err = json.Unmarshal(data, &p)       // JSON bytes → Struct
```

### 5. File Operations
```go
// Read file
data, err := os.ReadFile("file.txt")

// Write file
err := os.WriteFile("file.txt", data, 0644)

// Open file
file, err := os.OpenFile("file.txt", os.O_RDWR|os.O_CREATE|os.O_APPEND, 0666)
defer file.Close()

// Read at specific position
data := make([]byte, 100)
n, err := file.ReadAt(data, offset)
```

### 6. Binary Encoding
```go
// Int to bytes
buf := make([]byte, 8)
binary.BigEndian.PutUint64(buf, uint64(value))

// Bytes to int
value := binary.BigEndian.Uint64(buf)
```

### 7. Type Assertion
```go
var x interface{} = 42
y, ok := x.(int)        // Type assertion with check
if !ok {
    // Not an int
}
```

### 8. Command-Line Flags
```go
import "flag"

port := flag.Int("port", 8080, "Server port")
flag.Parse()            // Must call after defining flags
fmt.Println(*port)      // Dereference pointer
```

### 9. Network Operations
```go
// Listen
lis, err := net.Listen("tcp", ":8080")

// Dial
conn, err := net.Dial("tcp", "localhost:8080")
```

### 10. Time Operations
```go
time.Sleep(5 * time.Second)           // Sleep
ticker := time.NewTicker(2 * time.Second)  // Periodic timer
defer ticker.Stop()
for {
    select {
    case <-ticker.C:
        // Every 2 seconds
    }
}
```

## Common Gotchas

1. **Slices are references**: Modifying slice modifies original
   ```go
   s1 := []int{1, 2, 3}
   s2 := s1
   s2[0] = 99  // s1[0] is also 99!
   ```

2. **Zero values**: Uninitialized variables have zero values
   ```go
   var x int        // 0
   var s string     // ""
   var p *int       // nil
   ```

3. **Nil checks**: Always check for nil before dereferencing
   ```go
   if p != nil {
       *p = 5
   }
   ```

4. **Goroutine leaks**: Always have a way to stop goroutines
   ```go
   ctx, cancel := context.WithCancel(context.Background())
   go func() {
       for {
           select {
           case <-ctx.Done():
               return  // Exit goroutine
           }
       }
   }()
   ```

5. **Channel closing**: Only sender should close channel
   ```go
   close(ch)  // Sender closes
   ```

6. **Mutex deadlocks**: Don't lock twice in same goroutine
   ```go
   mu.Lock()
   mu.Lock()  // DEADLOCK!
   ```

7. **Defer order**: Defers execute in reverse order (LIFO)
   ```go
   defer fmt.Println("first")
   defer fmt.Println("second")
   // Prints: second, first
   ```

## Useful Standard Library Packages

- `fmt`: Formatting and printing
- `os`: Operating system interface
- `net`: Network operations
- `sync`: Synchronization primitives
- `context`: Context for cancellation
- `time`: Time operations
- `encoding/json`: JSON encoding/decoding
- `encoding/binary`: Binary encoding
- `flag`: Command-line flag parsing
- `log`: Logging
- `path/filepath`: File path operations

## Reading Code Tips

1. **Start with `main()`**: Find the entry point
2. **Follow the types**: Understand struct definitions
3. **Trace function calls**: See how data flows
4. **Look for interfaces**: Understand contracts
5. **Check error handling**: See how errors propagate
6. **Identify goroutines**: Understand concurrency
7. **Find mutexes**: Understand shared state protection

## Debugging Tips

```go
// Print with context
log.Printf("Processing message: %+v", msg)

// Print stack trace
log.Printf("%+v", err)  // With %+v for structs

// Check if channel is closed
val, ok := <-ch
if !ok {
    // Channel closed
}
```

---

**Remember**: Go is explicit and simple. If something seems complex, it's probably the algorithm, not the language!
