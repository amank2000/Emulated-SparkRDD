"""SparkContext-like interface for creating and executing RDDs."""

from __future__ import annotations

import itertools
from typing import Iterable, Optional

from .rdd import RDD
from .scheduler import Scheduler
from .utils import dumps, iter_lines, partition_data
from .webui import WebUI


class SC:
    def __init__(self, num_workers: int = 2, webui: bool = True, shuffle_partitions: Optional[int] = None):
        self.scheduler = Scheduler(num_workers=num_workers)
        self.scheduler.start()
        self.webui = WebUI(self.scheduler.tracker) if webui else None
        if self.webui:
            self.webui.start()
        self.shuffle_partitions = shuffle_partitions
        self._rdd_counter = itertools.count(1)

    def _new_rdd_id(self) -> str:
        return f"rdd-{next(self._rdd_counter)}"

    def stop(self):
        if self.webui:
            self.webui.stop()
        self.scheduler.stop()

    def parallelize(self, data: Iterable, num_partitions: int = 2) -> RDD:
        data_list = list(data)
        partitions = partition_data(data_list, num_partitions)
        partition_ids, locations = self.scheduler.store_partitions(partitions)
        rdd = RDD(self, partition_ids, locations)
        rdd.materialized = True
        rdd.materialized_level = "MEMORY"
        return rdd

    def textFile(self, path: str, num_partitions: int = 2) -> RDD:
        data_list = list(iter_lines(path))
        partitions = partition_data(data_list, num_partitions)
        partition_ids, locations = self.scheduler.store_partitions(partitions)
        rdd = RDD(self, partition_ids, locations)
        rdd.materialized = True
        rdd.materialized_level = "MEMORY"
        return rdd

    def _drop_partitions(self, rdd: RDD):
        self.scheduler.drop_partitions(rdd.partition_ids, rdd.locations)

    def _maybe_materialize(self, rdd: RDD):
        if not rdd.storage_level:
            return
        if rdd.materialized and rdd.materialized_level == rdd.storage_level:
            return
        root, pipeline = rdd._lineage()
        pipeline_ops = [(op, dumps(fn)) for op, fn in pipeline]
        description = f"cache({len(root.partition_ids)} partitions)"
        results = self.scheduler.run_action(
            root.partition_ids,
            root.locations,
            pipeline_ops,
            action="collect",
            description=description,
        )
        partitions = [part or [] for part in results]
        partition_ids, locations = self.scheduler.store_partitions(
            partitions,
            storage_level=rdd.storage_level,
        )
        if rdd.materialized and rdd.materialized_level != rdd.storage_level:
            self._drop_partitions(rdd)
        rdd.partition_ids = partition_ids
        rdd.locations = locations
        rdd.parent = None
        rdd.transformations = []
        rdd.materialized = True
        rdd.materialized_level = rdd.storage_level

    def _shuffle_reduce_by_key(
        self,
        rdd: RDD,
        func,
        num_partitions: Optional[int] = None,
        storage_level: str = "MEMORY",
    ) -> RDD:
        root, pipeline = rdd._lineage()
        pipeline_ops = [(op, dumps(fn)) for op, fn in pipeline]
        reduce_fn = dumps(func)
        shuffle_partitions = num_partitions or self.shuffle_partitions or len(root.partition_ids)
        partition_ids, locations = self.scheduler.run_shuffle_reduce_by_key(
            root.partition_ids,
            root.locations,
            pipeline_ops,
            reduce_fn,
            shuffle_partitions,
            storage_level=storage_level,
            description=f"reduceByKey({shuffle_partitions} partitions)",
        )
        rdd = RDD(self, partition_ids, locations)
        rdd.materialized = True
        rdd.materialized_level = storage_level
        return rdd

    def _run_action(self, rdd: RDD, action: str, action_fn=None, take_n: Optional[int] = None):
        self._maybe_materialize(rdd)
        root, pipeline = rdd._lineage()
        pipeline_ops = [(op, dumps(fn)) for op, fn in pipeline]
        action_fn_bytes = dumps(action_fn) if action_fn else None
        description = f"{action}({len(root.partition_ids)} partitions)"

        results = self.scheduler.run_action(
            root.partition_ids,
            root.locations,
            pipeline_ops,
            action,
            action_fn=action_fn_bytes,
            take_n=take_n,
            description=description,
        )

        if action == "collect":
            output = []
            for part in results:
                output.extend(part or [])
            return output
        if action == "count":
            return sum(results)
        if action == "reduce":
            values = [item for item in results if item is not None]
            if not values:
                return None
            acc = values[0]
            for item in values[1:]:
                acc = action_fn(acc, item)
            return acc
        if action == "take":
            output = []
            for part in results:
                output.extend(part or [])
                if len(output) >= (take_n or 0):
                    return output[: take_n or 0]
            return output
        raise ValueError(f"Unsupported action: {action}")
