-- SCD Type 1: overwrite. The table always shows the latest value, history is lost.

CREATE OR REPLACE TABLE dim_customer_scd1 USING DELTA AS
SELECT * FROM stg_customer_day1;

MERGE INTO dim_customer_scd1 AS t
USING stg_customer_day2 AS s
ON t.customer_id = s.customer_id
-- only rewrite rows that really changed. IS DISTINCT FROM treats NULL = NULL as equal.
WHEN MATCHED AND (t.name    IS DISTINCT FROM s.name
               OR t.city    IS DISTINCT FROM s.city
               OR t.segment IS DISTINCT FROM s.segment) THEN
  UPDATE SET name = s.name, city = s.city, segment = s.segment
WHEN NOT MATCHED THEN INSERT *;

SELECT * FROM dim_customer_scd1 ORDER BY customer_id;
