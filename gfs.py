"""
Google File System (GFS) Simulation
Simulates distributed file storage across multiple chunkservers
"""
import os
import json
import hashlib
from typing import Dict, List, Tuple
from collections import defaultdict


class ChunkServer:
    """Simulates a single chunkserver in GFS"""
    
    def __init__(self, server_id: str):
        self.server_id = server_id
        self.chunks: Dict[str, bytes] = {}  # chunk_handle -> data
        self.chunk_locations: Dict[str, str] = {}  # chunk_handle -> file_path
        
    def store_chunk(self, chunk_handle: str, data: bytes, file_path: str = None):
        """Store a chunk of data"""
        self.chunks[chunk_handle] = data
        if file_path:
            self.chunk_locations[chunk_handle] = file_path
            
    def read_chunk(self, chunk_handle: str) -> bytes:
        """Read a chunk of data"""
        return self.chunks.get(chunk_handle, b'')
    
    def delete_chunk(self, chunk_handle: str):
        """Delete a chunk"""
        if chunk_handle in self.chunks:
            del self.chunks[chunk_handle]
        if chunk_handle in self.chunk_locations:
            del self.chunk_locations[chunk_handle]


class GFS:
    """
    Google File System Simulation
    Manages file storage across multiple chunkservers with replication
    """
    
    def __init__(self, num_chunkservers: int = 3, replication_factor: int = 3):
        self.num_chunkservers = num_chunkservers
        self.replication_factor = replication_factor
        self.chunkservers: List[ChunkServer] = [
            ChunkServer(f"chunkserver_{i}") for i in range(num_chunkservers)
        ]
        self.file_to_chunks: Dict[str, List[str]] = {}  # file_path -> [chunk_handles]
        self.chunk_to_servers: Dict[str, List[int]] = {}  # chunk_handle -> [server_indices]
        self.chunk_size = 64 * 1024 * 1024  # 64MB chunks (typical GFS chunk size)
        
    def _generate_chunk_handle(self, file_path: str, chunk_index: int) -> str:
        """Generate a unique chunk handle"""
        content = f"{file_path}_{chunk_index}".encode()
        return hashlib.md5(content).hexdigest()
    
    def _get_replica_servers(self, chunk_handle: str) -> List[int]:
        """Get server indices for a chunk's replicas"""
        if chunk_handle not in self.chunk_to_servers:
            # Distribute replicas across different servers
            base_index = hash(chunk_handle) % self.num_chunkservers
            server_indices = [
                (base_index + i) % self.num_chunkservers 
                for i in range(self.replication_factor)
            ]
            self.chunk_to_servers[chunk_handle] = server_indices
        return self.chunk_to_servers[chunk_handle]
    
    def write_file(self, file_path: str, data: bytes) -> List[str]:
        """
        Write a file to GFS, splitting it into chunks
        Returns list of chunk handles
        """
        chunk_handles = []
        num_chunks = (len(data) + self.chunk_size - 1) // self.chunk_size
        
        for i in range(num_chunks):
            start = i * self.chunk_size
            end = min(start + self.chunk_size, len(data))
            chunk_data = data[start:end]
            
            chunk_handle = self._generate_chunk_handle(file_path, i)
            chunk_handles.append(chunk_handle)
            
            # Replicate chunk across multiple servers
            replica_servers = self._get_replica_servers(chunk_handle)
            for server_idx in replica_servers:
                self.chunkservers[server_idx].store_chunk(
                    chunk_handle, chunk_data, file_path
                )
        
        self.file_to_chunks[file_path] = chunk_handles
        return chunk_handles
    
    def read_file(self, file_path: str) -> bytes:
        """Read a complete file from GFS"""
        if file_path not in self.file_to_chunks:
            raise FileNotFoundError(f"File {file_path} not found in GFS")
        
        chunk_handles = self.file_to_chunks[file_path]
        data_parts = []
        
        for chunk_handle in chunk_handles:
            # Read from first available replica
            replica_servers = self._get_replica_servers(chunk_handle)
            for server_idx in replica_servers:
                chunk_data = self.chunkservers[server_idx].read_chunk(chunk_handle)
                if chunk_data:
                    data_parts.append(chunk_data)
                    break
        
        return b''.join(data_parts)
    
    def read_chunk(self, chunk_handle: str) -> bytes:
        """Read a specific chunk"""
        replica_servers = self._get_replica_servers(chunk_handle)
        for server_idx in replica_servers:
            chunk_data = self.chunkservers[server_idx].read_chunk(chunk_handle)
            if chunk_data:
                return chunk_data
        return b''
    
    def get_file_chunks(self, file_path: str) -> List[str]:
        """Get all chunk handles for a file"""
        return self.file_to_chunks.get(file_path, [])
    
    def get_chunk_location(self, chunk_handle: str) -> List[int]:
        """Get server indices where a chunk is stored"""
        return self._get_replica_servers(chunk_handle)
    
    def write_output(self, output_path: str, data: bytes):
        """Write output file to GFS"""
        return self.write_file(output_path, data)
    
    def list_files(self) -> List[str]:
        """List all files in GFS"""
        return list(self.file_to_chunks.keys())

