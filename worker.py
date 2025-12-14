"""
MapReduce Worker Node
Executes Map and Reduce tasks assigned by the Master
"""
import time
import threading
from typing import Dict, List, Tuple, Callable, Optional
import json


class MapReduceWorker:
    """
    Worker node that executes Map and Reduce tasks
    
    Responsibilities:
    1. Request tasks from master
    2. Execute map function on input splits
    3. Execute reduce function on intermediate data
    4. Report task completion/failure to master
    """
    
    def __init__(self, worker_id: str, master, gfs):
        self.worker_id = worker_id
        self.master = master
        self.gfs = gfs
        self.running = False
        self.current_task = None
        self.map_function: Optional[Callable] = None
        self.reduce_function: Optional[Callable] = None
        
    def register(self):
        """Register this worker with the master"""
        worker_info = {
            "worker_id": self.worker_id,
            "status": "ready"
        }
        self.master.register_worker(self.worker_id, worker_info)
    
    def set_map_function(self, map_func: Callable):
        """Set the map function to use"""
        self.map_function = map_func
    
    def set_reduce_function(self, reduce_func: Callable):
        """Set the reduce function to use"""
        self.reduce_function = reduce_func
    
    def execute_map_task(self, task) -> List[Tuple]:
        """
        Execute a map task
        
        This is the Map phase:
        1. Read input split from GFS
        2. Apply map function to generate intermediate (key, value) pairs
        3. Return intermediate results
        """
        print(f"[Worker {self.worker_id}] Starting map task {task.task_id}")
        
        try:
            # Read input data from GFS
            input_data = b''
            for chunk_handle in task.input_split.chunk_handles:
                chunk_data = self.gfs.read_chunk(chunk_handle)
                input_data += chunk_data
            
            # Decode to string (assuming text data)
            input_text = input_data.decode('utf-8', errors='ignore')
            
            # Apply map function
            if not self.map_function:
                raise ValueError("Map function not set")
            
            intermediate_results = []
            
            # Process input line by line (typical for MapReduce)
            for line in input_text.split('\n'):
                if line.strip():
                    # Map function processes each line
                    map_output = self.map_function(line)
                    if map_output:
                        intermediate_results.extend(map_output)
            
            print(f"[Worker {self.worker_id}] Map task {task.task_id} produced {len(intermediate_results)} intermediate pairs")
            return intermediate_results
            
        except Exception as e:
            print(f"[Worker {self.worker_id}] Map task {task.task_id} failed: {e}")
            raise
    
    def execute_reduce_task(self, task) -> List[Tuple]:
        """
        Execute a reduce task
        
        This is the Reduce phase:
        1. Get intermediate data for this reduce task (already shuffled and sorted)
        2. Group by key
        3. Apply reduce function to each key's values
        4. Return final results
        """
        print(f"[Worker {self.worker_id}] Starting reduce task {task.task_id}")
        
        try:
            # Get intermediate data assigned to this reduce task
            intermediate_data = self.master.get_intermediate_data_for_reduce(task.task_id)
            
            if not intermediate_data:
                print(f"[Worker {self.worker_id}] No intermediate data for reduce task {task.task_id}")
                return []
            
            # Shuffle and Sort: Group values by key
            # In real MapReduce, this is done automatically, but we simulate it here
            key_values = {}
            for key, value in intermediate_data:
                if key not in key_values:
                    key_values[key] = []
                key_values[key].append(value)
            
            # Sort keys (MapReduce automatically sorts keys)
            sorted_keys = sorted(key_values.keys())
            
            # Apply reduce function to each key
            if not self.reduce_function:
                raise ValueError("Reduce function not set")
            
            final_results = []
            for key in sorted_keys:
                values = key_values[key]
                # Reduce function processes all values for a key
                reduced_value = self.reduce_function(key, values)
                final_results.append((key, reduced_value))
            
            print(f"[Worker {self.worker_id}] Reduce task {task.task_id} produced {len(final_results)} final pairs")
            return final_results
            
        except Exception as e:
            print(f"[Worker {self.worker_id}] Reduce task {task.task_id} failed: {e}")
            raise
    
    def run(self):
        """Main worker loop - continuously request and execute tasks"""
        self.running = True
        self.register()
        
        print(f"[Worker {self.worker_id}] Started and ready for tasks")
        
        while self.running:
            try:
                # Phase 1: Execute map tasks
                if not self.master.all_map_tasks_completed():
                    task = self.master.get_next_map_task(self.worker_id)
                    if task:
                        self.current_task = task
                        try:
                            intermediate_data = self.execute_map_task(task)
                            self.master.report_map_task_completion(task.task_id, intermediate_data)
                        except Exception as e:
                            self.master.report_task_failure(task.task_id, str(e))
                        finally:
                            self.current_task = None
                
                # Phase 2: Execute reduce tasks (only after all map tasks complete)
                elif not self.master.all_reduce_tasks_completed():
                    task = self.master.get_next_reduce_task(self.worker_id)
                    if task:
                        self.current_task = task
                        try:
                            final_results = self.execute_reduce_task(task)
                            self.master.report_reduce_task_completion(task.task_id, final_results)
                        except Exception as e:
                            self.master.report_task_failure(task.task_id, str(e))
                        finally:
                            self.current_task = None
                
                else:
                    # All tasks completed, worker can rest
                    time.sleep(0.1)
                
                time.sleep(0.1)  # Small delay to avoid busy waiting
                
            except Exception as e:
                print(f"[Worker {self.worker_id}] Error in worker loop: {e}")
                time.sleep(1)
    
    def stop(self):
        """Stop the worker"""
        self.running = False
        print(f"[Worker {self.worker_id}] Stopped")

