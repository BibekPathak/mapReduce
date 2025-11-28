# MapReduceGoPro

A local distributed MapReduce system implemented in Go using concurrency. This project implements the core concepts from Google's MapReduce paper, allowing you to process large datasets by breaking them into smaller pieces that can be processed in parallel.

## Architecture

The system consists of three main components:

### 1. Master Node (`internal/master/`)

The Master coordinates the entire MapReduce job:

- **Task Tracking**: Maintains state for all map and reduce tasks (Idle, InProgress, Completed)
- **Task Scheduling**: Assigns tasks to workers on request
- **Fault Tolerance**: Detects tasks stuck in progress for >10 seconds and reassigns them
- **Phase Coordination**: Ensures all map tasks complete before starting reduce tasks

**Key Features:**
- Thread-safe task management using `sync.Mutex`
- Background goroutine for timeout detection
- Progress tracking for both map and reduce phases

### 2. Worker Node (`internal/worker/`)

Workers execute the actual MapReduce work:

- **Task Execution**: Requests tasks from Master and executes them
- **Map Phase**: Reads input files, applies map function, partitions results, writes intermediate files
- **Reduce Phase**: Reads intermediate files, groups by key, applies reduce function, writes output
- **Error Handling**: Reports failures and allows Master to reassign tasks

**Worker Loop:**
```go
for {
    task := master.RequestTask()
    if task.Type == Done {
        return
    }
    worker.Execute(task)
    master.ReportCompletion(task)
}
```

### 3. User API (`pkg/mapreduce/`)

Clean interface for users to define their MapReduce jobs:

```go
type MapFunc func(filename string, contents string) []KeyValue
type ReduceFunc func(key string, values []string) string
```

The orchestration function `runMapReduce` is in `cmd/main.go` to avoid import cycles. Users can call it directly or create their own main function.

## Master–Worker Flow

### Step 1: Initialization
1. Master is created with input files and number of reducers
2. All map tasks are initialized as `Idle`
3. All reduce tasks are initialized as `Idle`
4. Master starts timeout detection goroutine

### Step 2: Map Phase
1. Workers request tasks from Master
2. Master assigns available map tasks (changes state to `InProgress`)
3. Worker reads input file, calls user's `mapFn`
4. Worker partitions key-value pairs by hash(key) % nReduce
5. Worker writes intermediate files: `mr-mapTaskID-reduceID.json`
6. Worker reports completion to Master
7. Master marks task as `Completed`
8. Process repeats until all map tasks are done

### Step 3: Reduce Phase
1. Once all map tasks complete, Master starts assigning reduce tasks
2. Worker reads all intermediate files for its reduce ID
3. Worker groups values by key
4. Worker calls user's `reduceFn` for each key
5. Worker writes output file: `output/mr-out-reduceID.txt`
6. Worker reports completion to Master
7. Process repeats until all reduce tasks are done

### Step 4: Completion
1. Master detects all tasks are complete
2. Returns `DoneTask` to workers
3. Workers shut down gracefully

## Hash-based Partitioning

Keys are partitioned across reducers using a hash function:

```go
reducerID = hash(key) % nReduce
```

This ensures:
- Consistent partitioning (same key always goes to same reducer)
- Even distribution of keys across reducers
- Parallel processing of different keys

## File Conventions

### Intermediate Files
- Format: `mr-mapTaskID-reduceID.json`
- Contains: JSON-encoded array of KeyValue pairs
- Created during map phase
- Read during reduce phase

### Output Files
- Format: `output/mr-out-reduceID.txt`
- Contains: Sorted key-value pairs (one per line)
- Format: `key value`
- Keys are sorted alphabetically for deterministic output

## How to Run WordCount Example

### Prerequisites
- Go 1.21 or later

### Setup

1. **Create input files** (or use the provided examples):
   ```bash
   mkdir -p input
   echo "hello world hello" > input/file1.txt
   echo "world peace" > input/file2.txt
   ```

2. **Run the MapReduce job**:
   ```bash
   go run ./cmd
   ```

3. **Check results**:
   ```bash
   cat output/mr-out-*.txt
   ```

### Example Output

For input files containing:
- `file1.txt`: "hello world hello"
- `file2.txt`: "world peace"

The output might look like:
```
hello 2
world 2
peace 1
```

(Note: Words are partitioned across reducers, so they may appear in different output files)

## Project Structure

```
mapReduceGoPro/
├── cmd/
│   └── main.go              # Entry point with WordCount example
├── internal/
│   ├── master/
│   │   ├── master.go        # Master node implementation
│   │   └── task.go         # Task types and states
│   └── worker/
│       └── worker.go        # Worker node implementation
├── pkg/
│   └── mapreduce/
│       ├── mapreduce.go    # User API (Run function)
│       ├── types.go        # KeyValue, MapFunc, ReduceFunc
│       ├── partition.go    # Hash-based partitioning
│       └── fileio.go       # File I/O utilities
├── input/                   # Input files directory
├── output/                  # Output files directory
├── go.mod                   # Go module definition
└── README.md               # This file
```

## Key Features

### Concurrency
- Multiple workers run in parallel using goroutines
- Master coordinates work without blocking
- Thread-safe operations using mutexes

### Fault Tolerance
- Tasks stuck in progress for >10 seconds are automatically reassigned
- Workers can fail and tasks will be retried
- No work is lost due to worker failures

### Deterministic Output
- Keys are sorted alphabetically in output files
- Same input always produces same output
- Hash-based partitioning ensures consistent key distribution

### Clean API
- Users only need to implement two functions: `Map` and `Reduce`
- Framework handles all coordination, file I/O, and error handling
- Simple, functional programming style

## Writing Your Own MapReduce Job

1. **Define your Map function**:
   ```go
   func MyMap(filename string, contents string) []mapreduce.KeyValue {
       // Process contents and emit key-value pairs
       var kvs []mapreduce.KeyValue
       // ... your logic ...
       return kvs
   }
   ```

2. **Define your Reduce function**:
   ```go
   func MyReduce(key string, values []string) string {
       // Combine values for the key
       // ... your logic ...
       return result
   }
   ```

3. **Run your job**:
   ```go
   inputFiles := []string{"input/file1.txt", "input/file2.txt"}
   mapreduce.Run(inputFiles, 3, MyMap, MyReduce)
   ```

## Real-World Applications

This MapReduce pattern is used in:

- **Web Search**: Map finds keywords in webpages, Reduce ranks by relevance
- **Log Analysis**: Map parses log entries, Reduce counts errors by type
- **Machine Learning**: Map processes training examples, Reduce averages results
- **E-commerce**: Map processes purchases, Reduce finds popular products

## Implementation Details

### Task States
- `Idle`: Task is available for assignment
- `InProgress`: Task is currently being executed by a worker
- `Completed`: Task has finished successfully

### Timeout Detection
A background goroutine checks every second for tasks in `InProgress` state that have been running for more than 10 seconds. These are reset to `Idle` and can be reassigned.

### Thread Safety
All shared state in the Master is protected by `sync.Mutex` to prevent race conditions when multiple workers request tasks simultaneously.

## License

This is an educational implementation based on Google's MapReduce paper.

