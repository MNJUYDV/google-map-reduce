"""
MapReduce Framework
Main entry point for running MapReduce jobs
"""
import threading
import time
from typing import List, Callable, Dict
from gfs import GFS
from master import MapReduceMaster
from worker import MapReduceWorker


class MapReduceJob:
    """
    Represents a MapReduce job
    
    Coordinates the entire execution:
    1. Scatter Phase (Map): Distribute input splits to workers
    2. Shuffle and Sort: Partition intermediate data to reducers
    3. Gather Phase (Reduce): Aggregate results
    """
    
    def __init__(
        self,
        input_files: List[str],
        output_path: str,
        map_function: Callable,
        reduce_function: Callable,
        num_workers: int = 3,
        num_reduce_tasks: int = 3,
        num_chunkservers: int = 3
    ):
        self.input_files = input_files
        self.output_path = output_path
        self.map_function = map_function
        self.reduce_function = reduce_function
        self.num_workers = num_workers
        self.num_reduce_tasks = num_reduce_tasks
        
        # Initialize GFS
        self.gfs = GFS(num_chunkservers=num_chunkservers)
        
        # Initialize Master
        self.master = MapReduceMaster(self.gfs, num_reduce_tasks=num_reduce_tasks)
        
        # Initialize Workers
        self.workers: List[MapReduceWorker] = []
        self.worker_threads: List[threading.Thread] = []
        
    def prepare_input_data(self, input_data: Dict[str, str]):
        """
        Prepare input data by writing it to GFS
        This simulates data already being in GFS
        """
        print("[MapReduce] Preparing input data in GFS...")
        for file_path, content in input_data.items():
            data_bytes = content.encode('utf-8')
            self.gfs.write_file(file_path, data_bytes)
            print(f"[MapReduce] Wrote {file_path} to GFS ({len(data_bytes)} bytes)")
    
    def run(self):
        """
        Execute the MapReduce job
        
        This implements the full MapReduce flow:
        1. Scatter Phase: Create input splits and schedule map tasks
        2. Shuffle Phase: Partition intermediate data to reducers
        3. Gather Phase: Schedule reduce tasks and aggregate results
        4. Write final output to GFS
        """
        print("\n" + "="*60)
        print("Starting MapReduce Job")
        print("="*60)
        
        # Step 1: Create input splits (Scatter Phase preparation)
        print("\n[Phase 1] Scatter Phase - Creating Input Splits")
        print("-" * 60)
        self.master.create_input_splits(self.input_files)
        self.master.create_map_tasks()
        self.master.create_reduce_tasks()
        
        # Step 2: Start workers
        print(f"\n[Phase 2] Starting {self.num_workers} Worker Nodes")
        print("-" * 60)
        for i in range(self.num_workers):
            worker = MapReduceWorker(
                worker_id=f"worker_{i}",
                master=self.master,
                gfs=self.gfs
            )
            worker.set_map_function(self.map_function)
            worker.set_reduce_function(self.reduce_function)
            self.workers.append(worker)
            
            # Start worker in a separate thread
            thread = threading.Thread(target=worker.run, daemon=True)
            thread.start()
            self.worker_threads.append(thread)
            time.sleep(0.1)  # Small delay between worker starts
        
        # Step 3: Monitor job progress
        print("\n[Phase 3] Executing Map Tasks (Scatter Phase)")
        print("-" * 60)
        self.master.job_status = "running"
        
        # Wait for all map tasks to complete
        while not self.master.all_map_tasks_completed():
            status = self.master.get_job_status()
            print(f"\r[Status] Map: {status['map_tasks']['completed']}/{status['map_tasks']['total']} "
                  f"completed, {status['map_tasks']['in_progress']} in progress", end='')
            time.sleep(0.5)
        
        print("\n[Phase 3] All Map Tasks Completed!")
        print("-" * 60)
        
        # Step 4: Shuffle and Sort (automatic in our implementation)
        print("\n[Phase 4] Shuffle and Sort - Partitioning Intermediate Data")
        print("-" * 60)
        total_intermediate = sum(
            len(data) for data in self.master.intermediate_data.values()
        )
        print(f"Partitioned {total_intermediate} intermediate pairs to {self.num_reduce_tasks} reduce tasks")
        for reduce_id, data in self.master.intermediate_data.items():
            print(f"  {reduce_id}: {len(data)} pairs")
        
        # Step 5: Execute reduce tasks (Gather Phase)
        print("\n[Phase 5] Gather Phase - Executing Reduce Tasks")
        print("-" * 60)
        
        # Wait for all reduce tasks to complete
        while not self.master.all_reduce_tasks_completed():
            status = self.master.get_job_status()
            print(f"\r[Status] Reduce: {status['reduce_tasks']['completed']}/{status['reduce_tasks']['total']} "
                  f"completed, {status['reduce_tasks']['in_progress']} in progress", end='')
            time.sleep(0.5)
        
        print("\n[Phase 5] All Reduce Tasks Completed!")
        print("-" * 60)
        
        # Step 6: Collect and write final output
        print("\n[Phase 6] Collecting Final Results")
        print("-" * 60)
        final_output = []
        
        # Collect outputs from all reduce tasks
        for reduce_task_id in sorted(self.master.reduce_tasks.keys()):
            if reduce_task_id in self.master.reduce_outputs:
                final_output.extend(self.master.reduce_outputs[reduce_task_id])
        
        # Sort final output by key
        final_output.sort(key=lambda x: x[0])
        
        # Write output to GFS
        output_lines = [f"{key}\t{value}\n" for key, value in sorted(final_output)]
        output_content = ''.join(output_lines)
        self.gfs.write_output(self.output_path, output_content.encode('utf-8'))
        
        print(f"Final output written to {self.output_path}")
        print(f"Total output records: {len(final_output)}")
        
        # Step 7: Job complete
        self.master.job_status = "completed"
        print("\n" + "="*60)
        print("MapReduce Job Completed Successfully!")
        print("="*60)
        
        return final_output
    
    def get_output(self) -> str:
        """Read the final output from GFS"""
        output_data = self.gfs.read_file(self.output_path)
        return output_data.decode('utf-8')
    
    def stop_workers(self):
        """Stop all worker threads"""
        for worker in self.workers:
            worker.stop()
        # Threads will stop when daemon=True and main thread exits

