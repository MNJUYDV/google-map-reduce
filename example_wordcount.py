"""
Example: Word Count MapReduce Job
Demonstrates the MapReduce architecture with a classic word count example
"""
from mapreduce import MapReduceJob


def map_function(line: str):
    """
    Map function for word count
    
    Input: A line of text
    Output: List of (word, 1) pairs for each word in the line
    """
    words = line.strip().split()
    return [(word.lower(), 1) for word in words if word]


def reduce_function(key: str, values: list):
    """
    Reduce function for word count
    
    Input: A word (key) and list of counts (values)
    Output: Total count for that word
    """
    return sum(values)


def main():
    """
    Run a word count MapReduce job
    
    This demonstrates:
    1. Scatter Phase: Input data is split and distributed to map workers
    2. Map Phase: Each worker processes its split and emits (word, 1) pairs
    3. Shuffle Phase: Intermediate pairs are partitioned to reduce workers
    4. Reduce Phase: Each reducer sums counts for its assigned words
    5. Gather Phase: Final results are collected and written to output
    """
    print("="*70)
    print("Word Count MapReduce Example")
    print("="*70)
    
    # Sample input data (simulating large text files in GFS)
    input_data = {
        "input/file1.txt": """
        The quick brown fox jumps over the lazy dog.
        The dog was lazy but the fox was quick.
        Quick brown foxes jump over lazy dogs.
        """,
        "input/file2.txt": """
        MapReduce is a programming model for processing large datasets.
        The MapReduce framework handles parallelization and fault tolerance.
        MapReduce makes it easy to process petabytes of data.
        """,
        "input/file3.txt": """
        Distributed systems require careful design.
        Fault tolerance is essential in distributed systems.
        MapReduce provides automatic fault tolerance.
        """
    }
    
    # Create and configure the MapReduce job
    job = MapReduceJob(
        input_files=list(input_data.keys()),
        output_path="output/wordcount.txt",
        map_function=map_function,
        reduce_function=reduce_function,
        num_workers=3,
        num_reduce_tasks=3,
        num_chunkservers=3
    )
    
    # Prepare input data in GFS
    job.prepare_input_data(input_data)
    
    # Run the MapReduce job
    results = job.run()
    
    # Display results
    print("\n" + "="*70)
    print("Word Count Results (Top 20 words)")
    print("="*70)
    print(f"{'Word':<30} {'Count':>10}")
    print("-" * 42)
    
    # Sort by count (descending) and show top 20
    sorted_results = sorted(results, key=lambda x: x[1], reverse=True)
    for word, count in sorted_results[:20]:
        print(f"{word:<30} {count:>10}")
    
    print(f"\nTotal unique words: {len(results)}")
    print(f"Total word occurrences: {sum(count for _, count in results)}")
    
    # Show full output
    print("\n" + "="*70)
    print("Full Output (from GFS)")
    print("="*70)
    output = job.get_output()
    print(output)


if __name__ == "__main__":
    main()

