# Emulated Spark RDD

A resume-ready Python project that emulates a subset of Apache Spark's RDD API. It includes a minimal SparkContext-like driver, RDD lineage tracking, a tiny scheduler that dispatches tasks to worker processes, and a web UI for job monitoring.

## Features
- SparkContext-like `SC` with `parallelize` and `textFile`
- RDD transformations: `map`, `filter`, `flatMap`, `reduceByKey` (shuffle)
- RDD actions: `collect`, `count`, `reduce`, `take`
- Partition tracking with worker placement and storage levels (MEMORY/DISK)
- Task dispatch over local sockets (pickle/dill serialization)
- Shuffle pipeline with map + reduce stages and metrics
- Web UI at `http://127.0.0.1:4040` with stage-level progress and metrics

## Architecture (High-level)
Driver (SC) -> Scheduler -> Worker Nodes
- RDD keeps lineage of transformations.
- Scheduler serializes functions and sends tasks to workers.
- Worker caches partitions and runs pipelines per partition.
- Web UI reads job/task state from the scheduler tracker.

## Quick Start
1. Create a virtual environment (optional):
   ```bash
   python -m venv .venv
   source .venv/bin/activate
   ```
2. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```
3. Run a demo:
   ```bash
   python examples/demo_pipeline.py
   ```
4. Run wordcount:
   ```bash
   python examples/wordcount.py
   ```

## Usage Example
```python
from emuspark import SC

sc = SC(num_workers=3, webui=True)
try:
    rdd = sc.parallelize([1, 2, 3, 4, 5], num_partitions=2)
    result = rdd.filter(lambda x: x % 2 == 1).map(lambda x: x * 10).collect()
    print(result)
finally:
    sc.stop()
```

## Shuffle Example (reduceByKey)
```python
from emuspark import SC

sc = SC(num_workers=3, webui=True)
try:
    data = [("a", 1), ("b", 1), ("a", 2), ("b", 3)]
    result = sc.parallelize(data, num_partitions=2).reduceByKey(lambda a, b: a + b).collect()
    print(result)
finally:
    sc.stop()
```

## Persistence
```python
rdd = sc.parallelize(range(1000), num_partitions=4).map(lambda x: x * 2)
rdd.persist("DISK")
print(rdd.count())
```
Storage levels: `MEMORY` (default), `DISK`.

## Web UI
The Web UI is started automatically when `SC(webui=True)` and runs at:
- `http://127.0.0.1:4040`

It shows submitted jobs, stage-level progress, metrics, and errors. The page auto-refreshes every 2 seconds.

## Limitations (Intentional for clarity)
- No shuffle operations (e.g., reduceByKey)
- No fault tolerance or lineage-based recomputation after failures
- All communication is local (localhost) and uses lightweight processes

## Tests
```bash
pytest
```

## Benchmark
```bash
python scripts/bench.py
```

## Project Layout
```
Emulated-SparkRDD/
  emuspark/        # Core implementation
  examples/        # Demos
  tests/           # Basic tests
  data/            # Sample data
  scripts/         # Benchmarks
```
