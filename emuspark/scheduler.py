"""Lightweight scheduler that dispatches tasks to worker nodes."""

from __future__ import annotations

import itertools
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from multiprocessing import get_context
from multiprocessing.connection import Client
from typing import Dict, List, Optional, Tuple

from .utils import data_size_bytes, dumps, hash_partition
from .worker import worker_main


class JobTracker:
    def __init__(self):
        self._lock = threading.Lock()
        self._jobs: Dict[str, Dict] = {}
        self._job_counter = itertools.count(1)
        self._stage_counter = itertools.count(1)

    def create_job(self, description: str, total_tasks: int) -> str:
        with self._lock:
            job_id = f"job-{next(self._job_counter)}"
            self._jobs[job_id] = {
                "id": job_id,
                "description": description,
                "status": "running",
                "total_tasks": total_tasks,
                "completed_tasks": 0,
                "created_at": time.time(),
                "updated_at": time.time(),
                "errors": [],
                "metrics": {
                    "records_in": 0,
                    "records_out": 0,
                    "bytes_out": 0,
                    "shuffle_bytes": 0,
                },
                "stages": [],
                "_stage_map": {},
            }
        return job_id

    def create_stage(self, job_id: str, name: str, total_tasks: int, stage_type: str) -> str:
        with self._lock:
            job = self._jobs.get(job_id)
            if not job:
                raise KeyError(f"Unknown job: {job_id}")
            stage_id = f"stage-{next(self._stage_counter)}"
            stage = {
                "id": stage_id,
                "name": name,
                "type": stage_type,
                "status": "running",
                "total_tasks": total_tasks,
                "completed_tasks": 0,
                "created_at": time.time(),
                "updated_at": time.time(),
                "errors": [],
                "metrics": {
                    "records_in": 0,
                    "records_out": 0,
                    "bytes_out": 0,
                    "duration_ms": 0.0,
                },
            }
            job["stages"].append(stage)
            job["_stage_map"][stage_id] = stage
            job["updated_at"] = time.time()
        return stage_id

    def task_completed(self, job_id: str, stage_id: str, metrics: Optional[Dict] = None):
        metrics = metrics or {}
        with self._lock:
            job = self._jobs.get(job_id)
            if not job:
                return
            stage = job.get("_stage_map", {}).get(stage_id)
            if not stage:
                return
            stage["completed_tasks"] += 1
            stage_metrics = stage["metrics"]
            stage_metrics["records_in"] += metrics.get("records_in", 0)
            stage_metrics["records_out"] += metrics.get("records_out", 0)
            stage_metrics["bytes_out"] += metrics.get("bytes_out", 0)
            stage_metrics["duration_ms"] += metrics.get("duration_ms", 0.0)
            stage["updated_at"] = time.time()

            job["completed_tasks"] += 1
            job_metrics = job["metrics"]
            job_metrics["records_in"] += metrics.get("records_in", 0)
            job_metrics["records_out"] += metrics.get("records_out", 0)
            job_metrics["bytes_out"] += metrics.get("bytes_out", 0)
            job_metrics["shuffle_bytes"] += metrics.get("shuffle_bytes", 0)
            job["updated_at"] = time.time()

    def task_error(self, job_id: str, stage_id: str, error: str):
        with self._lock:
            job = self._jobs.get(job_id)
            if not job:
                return
            stage = job.get("_stage_map", {}).get(stage_id)
            if stage:
                stage["errors"].append(error)
                stage["updated_at"] = time.time()
            job["errors"].append(error)
            job["updated_at"] = time.time()

    def finish_stage(self, job_id: str, stage_id: str):
        with self._lock:
            job = self._jobs.get(job_id)
            if not job:
                return
            stage = job.get("_stage_map", {}).get(stage_id)
            if not stage:
                return
            stage["status"] = "finished"
            stage["updated_at"] = time.time()

    def finish_job(self, job_id: str):
        with self._lock:
            job = self._jobs.get(job_id)
            if not job:
                return
            job["status"] = "finished"
            job["updated_at"] = time.time()

    def add_job_metrics(self, job_id: str, metrics: Dict):
        with self._lock:
            job = self._jobs.get(job_id)
            if not job:
                return
            job_metrics = job["metrics"]
            job_metrics["records_in"] += metrics.get("records_in", 0)
            job_metrics["records_out"] += metrics.get("records_out", 0)
            job_metrics["bytes_out"] += metrics.get("bytes_out", 0)
            job_metrics["shuffle_bytes"] += metrics.get("shuffle_bytes", 0)
            job["updated_at"] = time.time()

    def snapshot(self) -> Dict[str, Dict]:
        with self._lock:
            output = {}
            for job_id, job in self._jobs.items():
                data = {k: v for k, v in job.items() if not k.startswith("_")}
                output[job_id] = data
            return output


class Scheduler:
    def __init__(
        self,
        num_workers: int = 2,
        host: str = "127.0.0.1",
        base_port: int = 5500,
        storage_root: str = "data/worker-storage",
    ):
        self.num_workers = num_workers
        self.host = host
        self.base_port = base_port
        self.storage_root = storage_root
        self.worker_ids: List[str] = []
        self.worker_addrs: Dict[str, Tuple[str, int]] = {}
        self._processes = []
        self.tracker = JobTracker()

    def start(self):
        ctx = get_context("spawn")
        os.makedirs(self.storage_root, exist_ok=True)
        for idx in range(self.num_workers):
            worker_id = f"worker-{idx}"
            port = self.base_port + idx
            storage_dir = os.path.join(self.storage_root, worker_id)
            process = ctx.Process(target=worker_main, args=(worker_id, self.host, port, storage_dir))
            process.daemon = True
            process.start()
            self._processes.append(process)
            self.worker_ids.append(worker_id)
            self.worker_addrs[worker_id] = (self.host, port)
        self._wait_for_workers()

    def _wait_for_workers(self, timeout: float = 3.0):
        deadline = time.time() + timeout
        for worker_id in self.worker_ids:
            host, port = self.worker_addrs[worker_id]
            while True:
                try:
                    conn = Client((host, port), authkey=b"emuspark")
                    conn.send({"type": "ping"})
                    conn.close()
                    break
                except Exception:
                    if time.time() >= deadline:
                        raise RuntimeError(f"Worker {worker_id} did not start on {host}:{port}")
                    time.sleep(0.05)

    def stop(self):
        for worker_id in list(self.worker_ids):
            host, port = self.worker_addrs[worker_id]
            try:
                conn = Client((host, port), authkey=b"emuspark")
                conn.send({"type": "shutdown"})
                conn.recv()
                conn.close()
            except Exception:
                pass
        for process in self._processes:
            process.join(timeout=1)

    def store_partitions(self, partitions: List[List], storage_level="MEMORY") -> Tuple[List[str], List[str]]:
        partition_ids = []
        locations = []
        storage_levels = storage_level
        if isinstance(storage_level, str):
            storage_levels = [storage_level] * len(partitions)

        for idx, (data, level) in enumerate(zip(partitions, storage_levels)):
            worker_id = self.worker_ids[idx % len(self.worker_ids)]
            host, port = self.worker_addrs[worker_id]
            partition_id = f"part-{int(time.time() * 1000)}-{idx}"
            conn = Client((host, port), authkey=b"emuspark")
            conn.send(
                {
                    "type": "store_partition",
                    "partition_id": partition_id,
                    "data": data,
                    "storage_level": level,
                }
            )
            conn.recv()
            conn.close()
            partition_ids.append(partition_id)
            locations.append(worker_id)
        return partition_ids, locations

    def drop_partitions(self, partition_ids: List[str], locations: List[str]):
        for partition_id, worker_id in zip(partition_ids, locations):
            host, port = self.worker_addrs[worker_id]
            try:
                conn = Client((host, port), authkey=b"emuspark")
                conn.send({"type": "drop_partition", "partition_id": partition_id})
                conn.recv()
                conn.close()
            except Exception:
                pass

    def _run_task(self, worker_id: str, partition_id: str, pipeline, action: str, action_fn, take_n):
        host, port = self.worker_addrs[worker_id]
        conn = Client((host, port), authkey=b"emuspark")
        conn.send(
            {
                "type": "run_task",
                "partition_id": partition_id,
                "pipeline": pipeline,
                "action": action,
                "action_fn": action_fn,
                "take_n": take_n,
            }
        )
        resp = conn.recv()
        conn.close()
        if resp["status"] != "ok":
            raise RuntimeError(resp.get("error", "Unknown worker error"))
        return resp.get("result"), resp.get("metrics", {})

    def _run_stage(
        self,
        job_id: str,
        stage_name: str,
        stage_type: str,
        partition_ids: List[str],
        locations: List[str],
        pipeline_ops: List[Tuple[str, bytes]],
        action: str,
        action_fn: Optional[bytes] = None,
        take_n: Optional[int] = None,
    ):
        total_tasks = len(partition_ids)
        stage_id = self.tracker.create_stage(job_id, stage_name, total_tasks, stage_type)

        results = [None] * total_tasks
        with ThreadPoolExecutor(max_workers=self.num_workers) as executor:
            future_map = {}
            for idx, (partition_id, worker_id) in enumerate(zip(partition_ids, locations)):
                future = executor.submit(
                    self._run_task,
                    worker_id,
                    partition_id,
                    pipeline_ops,
                    action,
                    action_fn,
                    take_n,
                )
                future_map[future] = idx

            for future in as_completed(future_map):
                idx = future_map[future]
                try:
                    result, metrics = future.result()
                    results[idx] = result
                    self.tracker.task_completed(job_id, stage_id, metrics)
                except Exception as exc:
                    self.tracker.task_error(job_id, stage_id, str(exc))
                    raise

        self.tracker.finish_stage(job_id, stage_id)
        return results

    def run_action(
        self,
        partition_ids: List[str],
        locations: List[str],
        pipeline_ops: List[Tuple[str, bytes]],
        action: str,
        action_fn: Optional[bytes] = None,
        take_n: Optional[int] = None,
        description: str = "",
    ):
        total_tasks = len(partition_ids)
        job_id = self.tracker.create_job(description or action, total_tasks)
        results = self._run_stage(
            job_id,
            stage_name=action,
            stage_type="action",
            partition_ids=partition_ids,
            locations=locations,
            pipeline_ops=pipeline_ops,
            action=action,
            action_fn=action_fn,
            take_n=take_n,
        )
        self.tracker.finish_job(job_id)
        return results

    def run_shuffle_reduce_by_key(
        self,
        partition_ids: List[str],
        locations: List[str],
        pipeline_ops: List[Tuple[str, bytes]],
        reduce_fn: bytes,
        shuffle_partitions: int,
        storage_level: str = "MEMORY",
        description: str = "shuffle-reduce",
    ) -> Tuple[List[str], List[str]]:
        map_tasks = len(partition_ids)
        reduce_tasks = shuffle_partitions
        job_id = self.tracker.create_job(description, map_tasks + reduce_tasks)

        mapped = self._run_stage(
            job_id,
            stage_name="shuffle-map",
            stage_type="shuffle-map",
            partition_ids=partition_ids,
            locations=locations,
            pipeline_ops=pipeline_ops,
            action="collect",
        )

        buckets: List[List[Tuple]] = [[] for _ in range(shuffle_partitions)]
        shuffle_bytes = 0
        for part in mapped:
            for key, value in part:
                bucket = hash_partition(key, shuffle_partitions)
                buckets[bucket].append((key, value))
        for bucket in buckets:
            shuffle_bytes += data_size_bytes(bucket)
        self.tracker.add_job_metrics(job_id, {"shuffle_bytes": shuffle_bytes})

        partition_ids2, locations2 = self.store_partitions(buckets, storage_level=storage_level)

        reduced = self._run_stage(
            job_id,
            stage_name="shuffle-reduce",
            stage_type="shuffle-reduce",
            partition_ids=partition_ids2,
            locations=locations2,
            pipeline_ops=[],
            action="reduce_by_key",
            action_fn=reduce_fn,
        )

        self.tracker.finish_job(job_id)
        self.drop_partitions(partition_ids2, locations2)
        final_partitions = [part or [] for part in reduced]
        new_ids, new_locations = self.store_partitions(final_partitions, storage_level=storage_level)
        return new_ids, new_locations
