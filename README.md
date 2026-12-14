# Mohammad Mahfooz Alam

**Databricks Lakehouse Architecture · Data Engineering · PySpark · AWS**

I design data pipelines and analytics platforms with Databricks, PySpark and SQL. I focus on keeping reports accurate when data arrives late, changes or gets processed twice. Over 15+ years in software engineering, I've also reviewed designs, built proofs of concept and mentored engineers.

Chennai, India · IIIT Allahabad graduate · [LinkedIn](https://www.linkedin.com/in/mahfoozalam/) · [Email](mailto:mahfooz.iiitian@gmail.com)

## Résumés

| Role | PDF | Word |
| --- | --- | --- |
| Principal Data Engineer | [View PDF](resumes/enhanced/Mohammad_Mahfooz_Alam_Principal_Data_Engineer.pdf) | [Download DOCX](resumes/enhanced/Mohammad_Mahfooz_Alam_Principal_Data_Engineer.docx?raw=true) |
| Data Architect | [View PDF](resumes/enhanced/Mohammad_Mahfooz_Alam_Data_Architect.pdf) | [Download DOCX](resumes/enhanced/Mohammad_Mahfooz_Alam_Data_Architect.docx?raw=true) |

## Databricks focus

I work on incremental processing, data quality and operational reporting. With Databricks dashboards and Genie, I'm exploring how teams can trace a cost spike from a summary report back to the usage records behind it.

I also maintain private repositories. The public examples below illustrate my approach using sample data.

## Selected public projects

### [Replaying usage events with Databricks SQL](https://github.com/mahfooziiitian/mahfooziiitian/blob/main/spark-lab/lakehouse.sql)

What happens when a usage charge drops from 100 to 80 micro-units and the corrected event arrives twice?

This Delta Lake example keeps the full event history in **bronze**, uses `MERGE` to retain the latest valid revision in **silver**, and sums costs by endpoint in **gold**. Replaying the sample batch should leave the corrected charge at 80 and the second endpoint at 20. The script includes a check for the expected total.

### [Which Spark join works best for endpoint cost reporting?](https://github.com/mahfooziiitian/mahfooziiitian/tree/main/spark-lab)

A local PySpark benchmark joins **2 million synthetic usage events** to a lookup mapping 1,000 endpoints to ten teams. Both plans produced the same totals for all ten teams. Median times were 196 ms for broadcast and 204 ms for sort-merge. The runs overlapped enough that I'd test on representative cluster data before forcing either plan.

### [From raw data to PostgreSQL](https://github.com/mahfooziiitian/data-processing)

Follow a Python and pandas ETL pipeline through extraction, cleaning, aggregation and loading. The repository also includes Lambda, Kappa and data mesh demonstrations.

**More learning resources** · [Kafka Connect file ingestion with Kafka 3.0 and ZooKeeper](https://github.com/mahfooziiitian/kafka-connect-file) · [Hive architecture and SQL tutorials](https://github.com/mahfooziiitian/hive-tutorial)

## Wider engineering toolkit

| Area | Tools and practices |
| --- | --- |
| Data platforms | Apache Spark, AWS, PostgreSQL, Hive |
| Pipeline reliability | Incremental loads, data quality checks, testing and replay |
| Development | Python, SQL, Scala, Java, Docker, Kubernetes |

## What I'm exploring

I'm interested in how teams attribute AI costs to models, endpoints and users, and how they verify answers from conversational analytics tools. I'm also exploring MCP integrations and using Copilot and Codex with code review and tests.

[Browse my repositories](https://github.com/mahfooziiitian?tab=repositories) or [get in touch](https://www.linkedin.com/in/mahfoozalam/) to compare approaches to Spark performance, streaming recovery or AI cost reporting.
