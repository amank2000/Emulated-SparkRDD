import time
from emuspark import SC


def local_pipeline(data):
    filtered = [x for x in data if x % 2 == 0]
    mapped = [x * 3 for x in filtered]
    return sum(mapped)


def rdd_pipeline(data, partitions=4):
    sc = SC(num_workers=2, webui=False, shuffle_partitions=partitions)
    try:
        rdd = sc.parallelize(data, num_partitions=partitions)
        result = rdd.filter(lambda x: x % 2 == 0).map(lambda x: x * 3).reduce(lambda a, b: a + b)
    finally:
        sc.stop()
    return result


def main():
    data = list(range(200_000))

    start = time.perf_counter()
    local_result = local_pipeline(data)
    local_time = time.perf_counter() - start

    start = time.perf_counter()
    rdd_result = rdd_pipeline(data)
    rdd_time = time.perf_counter() - start

    print("Local result:", local_result, "time:", f"{local_time:.3f}s")
    print("RDD result:", rdd_result, "time:", f"{rdd_time:.3f}s")


if __name__ == "__main__":
    main()
