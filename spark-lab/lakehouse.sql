-- Databricks SQL. Use an empty scratch schema. Run twice to test replay.
CREATE TABLE IF NOT EXISTS demo_bronze (
  event_id STRING, revision INT, endpoint STRING, cost_micros BIGINT
) USING DELTA;

INSERT INTO demo_bronze VALUES
  ('a', 1, 'chat', 100), ('a', 2, 'chat', 80),
  ('a', 2, 'chat', 80), ('b', 1, 'search', 20),
  ('c', 1, 'search', -10);

CREATE OR REPLACE VIEW demo_rejects AS
SELECT * FROM demo_bronze WHERE cost_micros < 0 OR cost_micros IS NULL;

CREATE TABLE IF NOT EXISTS demo_silver (
  event_id STRING, revision INT, endpoint STRING, cost_micros BIGINT
) USING DELTA;

-- Equal revisions must have identical payloads. Fail before choosing a winner.
SELECT assert_true(count(*) = 0, 'Conflicting event revisions')
FROM (
  SELECT event_id, revision FROM demo_bronze
  GROUP BY event_id, revision
  HAVING count(DISTINCT struct(endpoint, cost_micros)) > 1
);

MERGE INTO demo_silver AS target
USING (
  SELECT * FROM demo_bronze WHERE cost_micros >= 0
  QUALIFY row_number() OVER (PARTITION BY event_id ORDER BY revision DESC) = 1
) AS source
ON target.event_id = source.event_id
WHEN MATCHED AND source.revision > target.revision THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

CREATE OR REPLACE VIEW demo_gold AS
SELECT endpoint, sum(cost_micros) AS total_micros
FROM demo_silver GROUP BY endpoint;

SELECT assert_true(count(*) = 2 AND sum(cost_micros) = 100, 'Replay check failed')
FROM demo_silver;
SELECT * FROM demo_gold ORDER BY endpoint;
