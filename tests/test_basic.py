from emuspark import SC


def test_map_filter_reduce():
    sc = SC(num_workers=2, webui=False)
    try:
        rdd = sc.parallelize([1, 2, 3, 4], num_partitions=2)
        result = rdd.filter(lambda x: x % 2 == 0).map(lambda x: x * 2).collect()
        assert sorted(result) == [4, 8]
        total = rdd.reduce(lambda a, b: a + b)
        assert total == 10
    finally:
        sc.stop()


def test_reduce_by_key_and_cache():
    sc = SC(num_workers=2, webui=False)
    try:
        data = [("a", 1), ("b", 1), ("a", 2), ("b", 3)]
        rdd = sc.parallelize(data, num_partitions=2)
        reduced = rdd.reduceByKey(lambda a, b: a + b).cache()
        result = dict(reduced.collect())
        assert result == {"a": 3, "b": 4}
        assert reduced.count() == 2
    finally:
        sc.stop()
