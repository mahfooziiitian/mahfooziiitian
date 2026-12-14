"""Compare two joins on the same cached synthetic event stream."""
from statistics import median
from time import perf_counter

from pyspark.sql import SparkSession, functions as F


def run(spark):
    events = spark.range(2_000_000).selectExpr(
        "id % 1000 as endpoint", "id % 100 as cost_micros"
    ).cache()
    owners = spark.range(1000).selectExpr(
        "id as endpoint", "id % 10 as team"
    ).cache()
    assert events.count() == 2_000_000 and owners.count() == 1000
    queries = {
        hint: events.join(owners.hint(hint), "endpoint")
        .groupBy("team").sum("cost_micros")
        for hint in ("merge", "broadcast")
    }
    samples = {key: [] for key in queries}
    for key, query in queries.items():
        query.explain()
        query.collect()  # warm up both plans
    for i in range(6):
        for key in list(queries)[::1 if i % 2 == 0 else -1]:
            start = perf_counter()
            rows = queries[key].collect()
            samples[key].append(round((perf_counter() - start) * 1000))
            # Each team gets every tenth cost from 0..99, repeated 20,000 times.
            assert len(rows) == 10
            assert dict(rows) == {
                t: sum(range(t, 100, 10)) * 20_000 for t in range(10)
            }
    for key, times in samples.items():
        print(key, times, "median ms", median(times))


if __name__ == "__main__":
    session = (SparkSession.builder.master("local[2]")
               .appName("endpoint-costs")
               .config("spark.ui.enabled", "false")
               .config("spark.sql.adaptive.enabled", "false")
               .config("spark.sql.shuffle.partitions", "8").getOrCreate())
    try:
        run(session)
    finally:
        session.stop()
