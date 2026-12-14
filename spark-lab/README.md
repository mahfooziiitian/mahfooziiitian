# Attributing endpoint costs with Spark

Two independent examples use synthetic data. The benchmark assumes each endpoint belongs to one team. The SQL example handles corrections before reporting.

## Join benchmark

Run from the repository root with Java 17 and uv installed.

```sh
uv run --python 3.11 --with pyspark==3.5.5 python spark-lab/benchmark.py
```

[The script](benchmark.py) caches both inputs, prints the physical plans, warms each plan once and alternates execution order. Each timed action collects ten totals. An independent arithmetic check validates every team on every run.

| Plan | Six local runs (ms) | Median (ms) |
| --- | --- | ---: |
| Sort-merge | 193, 233, 182, 155, 215, 333 | 204 |
| Broadcast hash | 169, 213, 158, 179, 221, 226 | 196 |

PySpark 3.5.5 ran with two local threads, eight shuffle partitions and adaptive execution disabled. Broadcasting the 1,000-row lookup avoids sorting the two million events for the join. The aggregation still shuffles data. With only an 8 ms median gap and overlapping samples, these results give little reason to override the optimizer. Repeat with realistic key skew, lookup size and executor memory before choosing a hint.

## Replay and correction design

```mermaid
flowchart LR
  B[Bronze event history] -->|Invalid cost| R[Rejected rows]
  B -->|Latest valid revision per event| S[Silver current costs]
  S -->|Sum by endpoint| G[Gold report]
```

Run [lakehouse.sql](lakehouse.sql) twice in an empty, disposable Databricks schema, stopping on any error. Each run appends five rows to bronze. Silver should retain two events, and gold should report chat at 80 micro-units and search at 20. The correction replaces 100 with 80. The duplicate contributes nothing, and the negative cost remains available for review.

The example assumes non-null event IDs, revisions and endpoints. It scans all history to detect conflicts and keeps the latest valid revision. At larger scale, restrict reconciliation to changed keys and compare them with stored history. The SQL walkthrough has not been validated on a Databricks cluster.
