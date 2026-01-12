"""Worker process that stores partitions and executes tasks."""

from __future__ import annotations

import os
import time
import traceback
from multiprocessing.connection import Listener
from typing import Dict, List, Tuple

from .utils import dumps, loads, data_size_bytes


class WorkerServer:
    def __init__(
        self,
        worker_id: str,
        host: str,
        port: int,
        authkey: bytes = b"emuspark",
        storage_dir: str | None = None,
    ):
        self.worker_id = worker_id
        self.host = host
        self.port = port
        self.authkey = authkey
        self._partitions: Dict[str, List] = {}
        self._disk_partitions: Dict[str, str] = {}
        self.storage_dir = storage_dir or f"data/worker-{worker_id}"
        os.makedirs(self.storage_dir, exist_ok=True)

    def _run_pipeline(self, data: List, pipeline: List[Tuple[str, bytes]]) -> List:
        current = data
        for op, fn_bytes in pipeline:
            fn = loads(fn_bytes)
            if op == "map":
                current = list(map(fn, current))
            elif op == "filter":
                current = list(filter(fn, current))
            elif op == "flat_map":
                expanded = []
                for item in current:
                    expanded.extend(fn(item))
                current = expanded
            else:
                raise ValueError(f"Unsupported op: {op}")
        return current

    def _load_partition(self, partition_id: str) -> List:
        if partition_id in self._partitions:
            return self._partitions[partition_id]
        if partition_id in self._disk_partitions:
            path = self._disk_partitions[partition_id]
            with open(path, "rb") as handle:
                return loads(handle.read())
        return []

    def serve_forever(self):
        listener = Listener((self.host, self.port), authkey=self.authkey)
        while True:
            conn = listener.accept()
            try:
                msg = conn.recv()
                msg_type = msg.get("type")
                if msg_type == "shutdown":
                    conn.send({"status": "ok"})
                    conn.close()
                    break
                if msg_type == "ping":
                    conn.send({"status": "ok"})
                    continue
                if msg_type == "drop_partition":
                    partition_id = msg["partition_id"]
                    self._partitions.pop(partition_id, None)
                    if partition_id in self._disk_partitions:
                        path = self._disk_partitions.pop(partition_id)
                        if os.path.exists(path):
                            os.remove(path)
                    conn.send({"status": "ok"})
                    continue
                if msg_type == "store_partition":
                    partition_id = msg["partition_id"]
                    data = msg["data"]
                    storage_level = msg.get("storage_level", "MEMORY")
                    if storage_level == "DISK":
                        path = os.path.join(self.storage_dir, f"{partition_id}.bin")
                        with open(path, "wb") as handle:
                            handle.write(dumps(data))
                        self._disk_partitions[partition_id] = path
                        self._partitions.pop(partition_id, None)
                    else:
                        self._partitions[partition_id] = data
                    conn.send({"status": "ok"})
                elif msg_type == "run_task":
                    partition_id = msg["partition_id"]
                    pipeline = msg["pipeline"]
                    action = msg["action"]
                    action_fn = msg.get("action_fn")
                    take_n = msg.get("take_n")

                    start = time.time()
                    data = self._load_partition(partition_id)
                    records_in = len(data)
                    data = self._run_pipeline(data, pipeline)
                    records_out = len(data)

                    if action == "collect":
                        result = data
                    elif action == "count":
                        result = len(data)
                    elif action == "reduce":
                        fn = loads(action_fn)
                        if not data:
                            result = None
                        else:
                            acc = data[0]
                            for item in data[1:]:
                                acc = fn(acc, item)
                            result = acc
                    elif action == "take":
                        result = data[: take_n or 0]
                    elif action == "reduce_by_key":
                        fn = loads(action_fn)
                        acc_map = {}
                        for key, value in data:
                            if key in acc_map:
                                acc_map[key] = fn(acc_map[key], value)
                            else:
                                acc_map[key] = value
                        result = list(acc_map.items())
                    else:
                        raise ValueError(f"Unsupported action: {action}")

                    duration_ms = (time.time() - start) * 1000.0
                    conn.send(
                        {
                            "status": "ok",
                            "result": result,
                            "metrics": {
                                "records_in": records_in,
                                "records_out": records_out,
                                "bytes_out": data_size_bytes(result),
                                "duration_ms": duration_ms,
                            },
                        }
                    )
                else:
                    raise ValueError(f"Unknown message type: {msg_type}")
            except Exception as exc:  # pragma: no cover - defensive
                conn.send({"status": "error", "error": str(exc), "trace": traceback.format_exc()})
            finally:
                conn.close()


def worker_main(worker_id: str, host: str, port: int, storage_dir: str | None = None):
    server = WorkerServer(worker_id, host, port, storage_dir=storage_dir)
    server.serve_forever()
