"""
MapReduce Master Node
Coordinates the entire MapReduce job execution
"""
import time
import threading
from enum import Enum
from typing import Dict, List, Tuple, Optional, Callable
from dataclasses import dataclass
from collections import defaultdict
import json


class TaskStatus(Enum):
    PENDING = "pending"
    IN_PROGRESS = "in_progress"
    COMPLETED = "completed"
    FAILED = "failed"


@dataclass
class InputSplit:
    """Represents a split of input data"""
    split_id: int
    file_path: str
    chunk_handles: List[str]
    start_offset: int
    end_offset: int


@dataclass
class Task:
    """Represents a Map or Reduce task"""
    task_id: str
    task_type: str  # "map" or "reduce"
    status: TaskStatus
    input_split: Optional[InputSplit] = None
    key_range: Optional[Tuple[str, str]] = None  # For reduce tasks
    assigned_worker: Optional[str] = None
    start_time: Optional[float] = None
    attempts: int = 0
    max_attempts: int = 3


class MapReduceMaster:
    """
    Master node that coordinates MapReduce execution
    
    Responsibilities:
    1. Break input into splits
    2. Schedule map tasks to workers (with data locality)
    3. Schedule reduce tasks
    4. Monitor task progress
    5. Handle failures and retry tasks
    """
    
    def __init__(self, gfs, num_reduce_tasks: int = 3):
        self.gfs = gfs
        self.num_reduce_tasks = num_reduce_tasks
        self.input_splits: List[InputSplit] = []
        self.map_tasks: Dict[str, Task] = {}
        self.reduce_tasks: Dict[str, Task] = {}
        self.workers: Dict[str, Dict] = {}  # worker_id -> worker_info
        self.intermediate_data: Dict[str, List[Tuple]] = {}  # reduce_id -> [(key, value)]
        self.reduce_outputs: Dict[str, List[Tuple]] = {}  # reduce_task_id -> [(key, value)]
        self.lock = threading.Lock()
        self.job_status = "idle"  # idle, running, completed, failed
        
    def register_worker(self, worker_id: str, worker_info: Dict):
        """Register a worker node"""
        with self.lock:
            self.workers[worker_id] = worker_info
            print(f"[Master] Worker {worker_id} registered")
    
    def create_input_splits(self, input_files: List[str], split_size: int = 64 * 1024 * 1024):
        """
        Break input files into splits for parallel processing
        This is the "Scatter Phase" preparation
        """
        self.input_splits = []
        split_id = 0
        
        for file_path in input_files:
            chunk_handles = self.gfs.get_file_chunks(file_path)
            if not chunk_handles:
                continue
            
            # Create splits based on chunks
            for i, chunk_handle in enumerate(chunk_handles):
                split = InputSplit(
                    split_id=split_id,
                    file_path=file_path,
                    chunk_handles=[chunk_handle],
                    start_offset=0,
                    end_offset=split_size
                )
                self.input_splits.append(split)
                split_id += 1
        
        print(f"[Master] Created {len(self.input_splits)} input splits")
        return self.input_splits
    
    def create_map_tasks(self):
        """Create map tasks for each input split"""
        self.map_tasks = {}
        for split in self.input_splits:
            task_id = f"map_{split.split_id}"
            task = Task(
                task_id=task_id,
                task_type="map",
                status=TaskStatus.PENDING,
                input_split=split
            )
            self.map_tasks[task_id] = task
        print(f"[Master] Created {len(self.map_tasks)} map tasks")
    
    def create_reduce_tasks(self):
        """Create reduce tasks"""
        self.reduce_tasks = {}
        for i in range(self.num_reduce_tasks):
            task_id = f"reduce_{i}"
            task = Task(
                task_id=task_id,
                task_type="reduce",
                status=TaskStatus.PENDING
            )
            self.reduce_tasks[task_id] = task
        print(f"[Master] Created {len(self.reduce_tasks)} reduce tasks")
    
    def get_best_worker_for_split(self, split: InputSplit) -> Optional[str]:
        """
        Select worker with best data locality for a split
        Returns worker_id of worker that has the chunk locally
        """
        if not self.workers:
            return None
        
        # Get chunk locations
        chunk_handles = split.chunk_handles
        if not chunk_handles:
            return None
        
        # Find worker that has the chunk (data locality)
        for chunk_handle in chunk_handles:
            chunk_servers = self.gfs.get_chunk_location(chunk_handle)
            # In real system, we'd check which worker is on which server
            # For simulation, we'll use a simple hash-based assignment
            for worker_id in self.workers.keys():
                worker_hash = hash(worker_id) % len(self.gfs.chunkservers)
                if worker_hash in chunk_servers:
                    return worker_id
        
        # If no locality match, return any available worker
        return next(iter(self.workers.keys()))
    
    def get_next_map_task(self, worker_id: str) -> Optional[Task]:
        """Get next pending map task for a worker (with data locality)"""
        with self.lock:
            # Find pending map task
            for task in self.map_tasks.values():
                if task.status == TaskStatus.PENDING:
                    # Try to assign to worker with data locality
                    best_worker = self.get_best_worker_for_split(task.input_split)
                    if best_worker == worker_id or not task.assigned_worker:
                        task.status = TaskStatus.IN_PROGRESS
                        task.assigned_worker = worker_id
                        task.start_time = time.time()
                        task.attempts += 1
                        print(f"[Master] Assigned {task.task_id} to {worker_id}")
                        return task
            return None
    
    def get_next_reduce_task(self, worker_id: str) -> Optional[Task]:
        """Get next pending reduce task for a worker"""
        with self.lock:
            for task in self.reduce_tasks.values():
                if task.status == TaskStatus.PENDING:
                    task.status = TaskStatus.IN_PROGRESS
                    task.assigned_worker = worker_id
                    task.start_time = time.time()
                    task.attempts += 1
                    print(f"[Master] Assigned {task.task_id} to {worker_id}")
                    return task
            return None
    
    def report_map_task_completion(self, task_id: str, intermediate_data: List[Tuple]):
        """Worker reports completion of a map task"""
        with self.lock:
            if task_id not in self.map_tasks:
                return False
            
            task = self.map_tasks[task_id]
            task.status = TaskStatus.COMPLETED
            
            # Partition intermediate data to reduce tasks
            self._partition_intermediate_data(intermediate_data)
            
            print(f"[Master] Map task {task_id} completed")
            return True
    
    def report_reduce_task_completion(self, task_id: str, output_data: List[Tuple]):
        """Worker reports completion of a reduce task"""
        with self.lock:
            if task_id not in self.reduce_tasks:
                return False
            
            task = self.reduce_tasks[task_id]
            task.status = TaskStatus.COMPLETED
            self.reduce_outputs[task_id] = output_data
            print(f"[Master] Reduce task {task_id} completed with {len(output_data)} output pairs")
            return True
    
    def report_task_failure(self, task_id: str, error: str):
        """Worker reports task failure"""
        with self.lock:
            task = None
            if task_id in self.map_tasks:
                task = self.map_tasks[task_id]
            elif task_id in self.reduce_tasks:
                task = self.reduce_tasks[task_id]
            
            if not task:
                return
            
            print(f"[Master] Task {task_id} failed: {error}")
            
            # Retry if attempts < max_attempts
            if task.attempts < task.max_attempts:
                task.status = TaskStatus.PENDING
                task.assigned_worker = None
                task.start_time = None
                print(f"[Master] Retrying task {task_id} (attempt {task.attempts + 1}/{task.max_attempts})")
            else:
                task.status = TaskStatus.FAILED
                print(f"[Master] Task {task_id} failed after {task.max_attempts} attempts")
    
    def _partition_intermediate_data(self, intermediate_data: List[Tuple]):
        """
        Partition intermediate (key, value) pairs to reduce tasks
        This is part of the shuffle phase
        """
        for key, value in intermediate_data:
            # Hash partition: assign key to reduce task based on hash
            reduce_id = hash(key) % self.num_reduce_tasks
            reduce_task_id = f"reduce_{reduce_id}"
            
            if reduce_task_id not in self.intermediate_data:
                self.intermediate_data[reduce_task_id] = []
            
            self.intermediate_data[reduce_task_id].append((key, value))
    
    def get_intermediate_data_for_reduce(self, reduce_task_id: str) -> List[Tuple]:
        """Get all intermediate data assigned to a reduce task"""
        return self.intermediate_data.get(reduce_task_id, [])
    
    def all_map_tasks_completed(self) -> bool:
        """Check if all map tasks are completed"""
        return all(
            task.status == TaskStatus.COMPLETED 
            for task in self.map_tasks.values()
        )
    
    def all_reduce_tasks_completed(self) -> bool:
        """Check if all reduce tasks are completed"""
        return all(
            task.status == TaskStatus.COMPLETED 
            for task in self.reduce_tasks.values()
        )
    
    def get_job_status(self) -> Dict:
        """Get current job status"""
        with self.lock:
            map_completed = sum(1 for t in self.map_tasks.values() if t.status == TaskStatus.COMPLETED)
            reduce_completed = sum(1 for t in self.reduce_tasks.values() if t.status == TaskStatus.COMPLETED)
            
            return {
                "job_status": self.job_status,
                "map_tasks": {
                    "total": len(self.map_tasks),
                    "completed": map_completed,
                    "in_progress": sum(1 for t in self.map_tasks.values() if t.status == TaskStatus.IN_PROGRESS),
                    "failed": sum(1 for t in self.map_tasks.values() if t.status == TaskStatus.FAILED)
                },
                "reduce_tasks": {
                    "total": len(self.reduce_tasks),
                    "completed": reduce_completed,
                    "in_progress": sum(1 for t in self.reduce_tasks.values() if t.status == TaskStatus.IN_PROGRESS),
                    "failed": sum(1 for t in self.reduce_tasks.values() if t.status == TaskStatus.FAILED)
                },
                "workers": len(self.workers)
            }

