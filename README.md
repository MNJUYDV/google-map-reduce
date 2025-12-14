# google-map-reduce

# Google MapReduce Architecture Implementation

This project implements a simplified version of Google's MapReduce architecture to demonstrate how large-scale distributed data processing works. The implementation includes all key components: GFS (Google File System), Master node, Worker nodes, and the complete MapReduce execution flow.

## Architecture Overview

MapReduce is a programming model and framework for processing and generating large datasets in a distributed, parallel manner. The architecture consists of three main phases:

### 1. Scatter Phase (The Map)

**Input Splitting**: The MapReduce master breaks the input data (stored in GFS) into thousands of independent **Input Splits**.

**Map Function Execution**: 
- The user-defined `Map()` function runs across all worker nodes simultaneously
- **Data Locality**: The framework ensures tasks run on machines that already store the input split, avoiding costly network transfers
- Each map task processes its assigned split independently

**Intermediate Output**: 
- The Map function processes input data (e.g., counting word occurrences) 
- Generates a massive number of intermediate `<key, value>` pairs
- Example: `("the", 1)`, `("quick", 1)`, `("brown", 1)`, etc.

### 2. Shuffle and Sort Phase

**Partitioning**: 
- Intermediate data is partitioned across the network to assigned Reduce workers
- Keys are hashed to determine which reducer they belong to
- This ensures all values for the same key go to the same reducer

**Sorting**: 
- On the reducer side, data is automatically sorted by key
- This groups all values associated with the same key together
- Example: `("the", [1, 1, 1, 1, ...])`

### 3. Gather Phase (The Reduce)

**Reduce Function Execution**:
- The user-defined `Reduce()` function receives a single key and a list of all associated values
- Performs the final aggregation (e.g., summing all the '1's)
- Example: `Reduce("the", [1, 1, 1, 1])` → `("the", 4)`

**Output Writing**:
- Final, consolidated output is written back to GFS
- Results are stored in a distributed, fault-tolerant manner

## Key Features

### Fault Tolerance
- **Automatic Task Retry**: If a task fails, it's automatically retried on a healthy machine
- **Replication**: GFS stores multiple replicas of each chunk across different servers
- **Task Monitoring**: Master continuously monitors task progress and handles failures

### Data Locality
- Tasks are scheduled on workers that have local access to input data
- Minimizes network transfers and improves performance
- Critical for processing petabytes of data efficiently

### Scalability
- Can scale to thousands of machines
- Processes data in parallel across all available workers
- Handles both small and massive datasets

## Project Structure

```
map-reduce/
├── gfs.py                 # Google File System simulation
├── master.py              # MapReduce Master node
├── worker.py              # MapReduce Worker node
├── mapreduce.py           # Main MapReduce framework
├── example_wordcount.py   # Example word count job
└── README.md             # This file
```

## Components

### GFS (gfs.py)
- **ChunkServer**: Simulates individual storage servers
- **GFS**: Manages file storage across multiple chunkservers
- **Replication**: Stores multiple copies of each chunk for fault tolerance
- **Chunking**: Splits large files into 64MB chunks (typical GFS chunk size)

### Master (master.py)
- **Input Split Management**: Breaks input files into manageable splits
- **Task Scheduling**: Assigns map and reduce tasks to workers
- **Data Locality**: Selects workers with local data access
- **Progress Monitoring**: Tracks task status and handles failures
- **Shuffle Coordination**: Partitions intermediate data to reducers

### Worker (worker.py)
- **Map Task Execution**: Runs map function on input splits
- **Reduce Task Execution**: Runs reduce function on intermediate data
- **Task Reporting**: Reports completion/failure to master
- **Parallel Processing**: Executes tasks concurrently

### MapReduce Framework (mapreduce.py)
- **Job Coordination**: Orchestrates the entire MapReduce execution
- **Phase Management**: Manages scatter, shuffle, and gather phases
- **Output Collection**: Aggregates final results from all reducers

## Usage

### Running the Word Count Example

```bash
python example_wordcount.py
```

This will:
1. Create input data in GFS
2. Split data into input splits
3. Execute map tasks across workers
4. Shuffle and sort intermediate data
5. Execute reduce tasks
6. Collect and display final results

### Creating Your Own MapReduce Job

```python
from mapreduce import MapReduceJob

def my_map_function(line: str):
    # Process each line and emit (key, value) pairs
    return [(key, value) for ...]

def my_reduce_function(key: str, values: list):
    # Aggregate values for a key
    return aggregated_result

# Prepare input data
input_data = {
    "input/file1.txt": "your data here",
    "input/file2.txt": "more data here"
}

# Create and run job
job = MapReduceJob(
    input_files=list(input_data.keys()),
    output_path="output/result.txt",
    map_function=my_map_function,
    reduce_function=my_reduce_function,
    num_workers=3,
    num_reduce_tasks=3
)

job.prepare_input_data(input_data)
results = job.run()
```

## Execution Flow

```
1. Input Data in GFS
   ↓
2. Master creates Input Splits
   ↓
3. Master schedules Map Tasks (with data locality)
   ↓
4. Workers execute Map Function → Intermediate (key, value) pairs
   ↓
5. Shuffle: Partition intermediate data to Reducers
   ↓
6. Sort: Group values by key on each Reducer
   ↓
7. Workers execute Reduce Function → Final (key, value) pairs
   ↓
8. Master collects outputs → Write to GFS
```

## Key Concepts Demonstrated

1. **Distributed Processing**: Tasks run in parallel across multiple workers
2. **Data Locality**: Tasks run where data is stored
3. **Fault Tolerance**: Failed tasks are automatically retried
4. **Automatic Parallelization**: Framework handles parallel execution
5. **Scalability**: Can process data that doesn't fit in memory
6. **Simple Programming Model**: Users only write map and reduce functions

## Real-World Impact

This simple, powerful abstraction allows complex analytical tasks to:
- **Run in hours instead of years** on single machines
- **Process petabytes of data** across thousands of machines
- **Automatically handle failures** by re-running failed tasks
- **Scale linearly** with the number of machines

## Limitations of This Implementation

This is a **simplified educational implementation**. Real Google MapReduce includes:
- Network communication between distributed machines
- More sophisticated fault tolerance
- Dynamic worker addition/removal
- Combiner functions for local aggregation
- More complex scheduling algorithms
- Actual distributed file system (not simulated)

## References

- [MapReduce: Simplified Data Processing on Large Clusters](https://research.google/pubs/pub62/) - Original Google paper
- [The Google File System](https://research.google/pubs/pub51/) - GFS paper

## License

This is an educational implementation for understanding MapReduce architecture.

