"""Run from the repository root. All data stays in temporary Spark views."""
from pyspark.sql import SparkSession

spark = (SparkSession.builder.master("local[2]").appName("replay-demo")
         .config("spark.ui.enabled", "false")
         .config("spark.sql.shuffle.partitions", "2").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
sql = spark.sql

# Each correction replaces the entire charge. Revisions increase per event.
batch = sql("""
    SELECT * FROM VALUES
      ('a', 1, 100), ('a', 2, 80), ('a', 2, 80), ('b', 1, 20)
    AS charges(event_id, revision, cost)
""")


def report(events):
    events.createOrReplaceTempView("events")
    conflicts = sql("""
        SELECT event_id, revision FROM events
        GROUP BY event_id, revision HAVING COUNT(DISTINCT cost) > 1
    """)
    if conflicts.take(1):
        raise ValueError("Conflicting costs for the same event and revision")

    sql("""
        CREATE OR REPLACE TEMP VIEW latest AS
        SELECT event_id, cost FROM (
            SELECT *, ROW_NUMBER() OVER (
                PARTITION BY event_id ORDER BY revision DESC
            ) AS rn FROM events
        ) ranked WHERE rn = 1
    """)
    return tuple(sql("""
        SELECT (SELECT SUM(cost) FROM events),
               (SELECT SUM(cost) FROM (SELECT DISTINCT * FROM events) unique_rows),
               (SELECT SUM(cost) FROM latest)
    """).first())


try:
    for label, events, expected in [
        ("First delivery", batch, (280, 200, 100)),
        ("Full replay", batch.unionAll(batch), (560, 200, 100)),
    ]:
        totals = report(events)
        print(f"{label}: raw={totals[0]}, distinct={totals[1]}, latest={totals[2]}")
        if totals != expected:
            raise AssertionError((totals, expected))

    try:
        report(batch.unionAll(sql("SELECT 'a', 2, 90")))
    except ValueError as error:
        print(f"Rejected: {error}")
    else:
        raise AssertionError("Conflicting revision accepted")
finally:
    spark.stop()
