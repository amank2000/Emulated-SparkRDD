"""Utility helpers for serialization and data partitioning."""

from __future__ import annotations

import hashlib
import math
from typing import Iterable, List, Sequence, Tuple

try:
    import dill as _serializer
except Exception:  # pragma: no cover - optional dependency
    import pickle as _serializer


def dumps(obj) -> bytes:
    return _serializer.dumps(obj)


def loads(data: bytes):
    return _serializer.loads(data)

def data_size_bytes(obj) -> int:
    return len(dumps(obj))


def hash_partition(key, num_partitions: int) -> int:
    digest = hashlib.md5(str(key).encode("utf-8")).hexdigest()
    return int(digest, 16) % num_partitions


def partition_data(data: Sequence, num_partitions: int) -> List[List]:
    if num_partitions <= 0:
        raise ValueError("num_partitions must be >= 1")
    if not data:
        return [[] for _ in range(num_partitions)]

    n = len(data)
    chunk = int(math.ceil(n / num_partitions))
    partitions = []
    for i in range(0, n, chunk):
        partitions.append(list(data[i : i + chunk]))

    while len(partitions) < num_partitions:
        partitions.append([])
    return partitions


def iter_lines(path: str) -> Iterable[str]:
    with open(path, "r", encoding="utf-8") as handle:
        for line in handle:
            yield line.rstrip("\n")
