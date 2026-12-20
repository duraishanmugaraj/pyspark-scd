-- CDC, part 1: apply a change feed to keep an exact mirror of the source table.
-- Upserts overwrite (Type 1), deletes remove the row,
-- stale or replayed events are ignored.

CREATE OR REPLACE TABLE customer_mirror (
  customer_id INT, name STRING, city STRING, segment STRING,
  lsn BIGINT  -- the last log position applied to this row
) USING DELTA;

-- 1. A batch can hold many events per key. Keep only the last one, by log position.
CREATE OR REPLACE TEMP VIEW cdc_latest AS
SELECT op, customer_id, name, city, segment, lsn
FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY lsn DESC) AS rn
  FROM cdc_customer_events
) WHERE rn = 1;

-- 2. One MERGE handles insert, update and delete.
MERGE INTO customer_mirror AS t
USING cdc_latest AS s
ON t.customer_id = s.customer_id
WHEN MATCHED AND s.lsn > t.lsn AND s.op = 'd' THEN DELETE
WHEN MATCHED AND s.lsn > t.lsn THEN
  UPDATE SET name = s.name, city = s.city, segment = s.segment, lsn = s.lsn
WHEN NOT MATCHED AND s.op != 'd' THEN
  INSERT (customer_id, name, city, segment, lsn)
  VALUES (s.customer_id, s.name, s.city, s.segment, s.lsn);

SELECT * FROM customer_mirror ORDER BY customer_id;
