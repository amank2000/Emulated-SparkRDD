from emuspark import SC

if __name__ == "__main__":
    sc = SC(num_workers=2, webui=True)
    try:
        rdd = sc.textFile("data/sample.txt", num_partitions=2)
        counts = (
            rdd.flatMap(lambda line: line.split())
            .map(lambda word: (word, 1))
            .reduceByKey(lambda a, b: a + b)
        )
        print("Word counts:", sorted(counts.collect()))
        if sc.webui:
            input("Web UI running at http://127.0.0.1:4040 - press Enter to stop... ")
    finally:
        sc.stop()
