# Why SELECT DISTINCT can double a charge in Spark SQL

A billing report passes a replay test. Can its total still be wrong? Run this experiment with four synthetic rows.

## 1. Predict the bill

| Event | Revision | Cost in micro-units | Meaning |
|---|---:|---:|---|
| a | 1 | 100 | Initial charge |
| a | 2 | 80 | Correction replacing 100 |
| a | 2 | 80 | Retry of the correction |
| b | 1 | 20 | Separate charge |

The customer owes **80 + 20 = 100**. The source sends replacement amounts. If the source sent adjustments like −20 instead, discarding older entries would lose the original charge.

## 2. Run the experiment

From the repository root with Java 17 and uv installed, run [demo.py](demo.py).

```sh
uv run --python 3.11 --with pyspark==3.5.5 python tutorials/01-spark-replay/demo.py
```

The script creates temporary views and checks three totals. The second run appends the original batch to itself in memory.

| Calculation | First delivery | Full replay |
|---|---:|---:|
| Sum all rows | 280 | 560 |
| Sum distinct rows | 200 | 200 |
| Sum latest revisions | 100 | 100 |

DISTINCT removes the second copy of 80. It keeps both 100 and 80 because the revisions differ. A stable total can still be wrong.

## 3. Choose one revision per event

The demo first rejects conflicting costs for the same event and revision. That makes ties safe because identical copies have the same cost. It assumes non-null fields and increasing revision numbers per event.

```sql
WITH ranked AS (
  SELECT event_id, cost,
         ROW_NUMBER() OVER (
           PARTITION BY event_id ORDER BY revision DESC
         ) AS rn
  FROM events
)
SELECT SUM(cost) FROM ranked WHERE rn = 1;
```

Partitioning gives each event its own ranking. Ordering by revision means a late copy of revision 1 cannot overwrite revision 2. The final filter keeps one row per event.

## 4. Break the assumption

The last test sends a second value of 90 for event a, revision 2. Spark has no business rule for choosing between 80 and 90. The demo stops that calculation and reports the conflict.

Try adding event c with a cost of 80. The correct total becomes 180. Why would SUM(DISTINCT cost) lose money here?

For a persistent version, see the [Databricks Delta MERGE example](../../spark-lab/lakehouse.sql). The local demo ranks the full history. A job reading only new batches also needs to compare incoming revisions with stored versions.
