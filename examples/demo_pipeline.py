from emuspark import SC

if __name__ == "__main__":
    sc = SC(num_workers=3, webui=True)
    try:
        data = list(range(20))
        rdd = sc.parallelize(data, num_partitions=4)
        result = (
            rdd.filter(lambda x: x % 2 == 0)
            .map(lambda x: x * 10)
            .take(5)
        )
        print("Result:", result)
        if sc.webui:
            input("Web UI running at http://127.0.0.1:4040 - press Enter to stop... ")
    finally:
        sc.stop()
