"""RDD object with lineage tracking and core transformations/actions."""

from __future__ import annotations

from typing import Callable, List, Optional, Tuple


class RDD:
    def __init__(
        self,
        sc,
        partition_ids: List[str],
        locations: List[str],
        parent: Optional["RDD"] = None,
        transformations: Optional[List[Tuple[str, Callable]]] = None,
        rdd_id: Optional[str] = None,
    ):
        self.sc = sc
        self.partition_ids = partition_ids
        self.locations = locations
        self.parent = parent
        self.transformations = transformations or []
        self.rdd_id = rdd_id or self.sc._new_rdd_id()
        self.storage_level: Optional[str] = None
        self.materialized = False
        self.materialized_level: Optional[str] = None

    def map(self, func: Callable) -> "RDD":
        return RDD(
            self.sc,
            self.partition_ids,
            self.locations,
            parent=self,
            transformations=[("map", func)],
        )

    def filter(self, func: Callable) -> "RDD":
        return RDD(
            self.sc,
            self.partition_ids,
            self.locations,
            parent=self,
            transformations=[("filter", func)],
        )

    def flatMap(self, func: Callable) -> "RDD":
        return RDD(
            self.sc,
            self.partition_ids,
            self.locations,
            parent=self,
            transformations=[("flat_map", func)],
        )

    def reduceByKey(
        self,
        func: Callable,
        num_partitions: Optional[int] = None,
        storage_level: str = "MEMORY",
    ) -> "RDD":
        return self.sc._shuffle_reduce_by_key(
            self,
            func,
            num_partitions=num_partitions,
            storage_level=storage_level,
        )

    def persist(self, storage_level: str = "MEMORY") -> "RDD":
        self.storage_level = storage_level
        return self

    def cache(self) -> "RDD":
        return self.persist("MEMORY")

    def unpersist(self):
        if self.materialized:
            self.sc._drop_partitions(self)
        self.storage_level = None
        self.materialized = False
        self.materialized_level = None

    def _lineage(self):
        pipeline = []
        current = self
        while current.parent is not None:
            pipeline.extend(current.transformations)
            current = current.parent
        pipeline.reverse()
        return current, pipeline

    def collect(self):
        return self.sc._run_action(self, "collect")

    def count(self) -> int:
        return self.sc._run_action(self, "count")

    def reduce(self, func: Callable):
        return self.sc._run_action(self, "reduce", action_fn=func)

    def take(self, n: int):
        return self.sc._run_action(self, "take", take_n=n)

    def __iter__(self):
        return iter(self.collect())
