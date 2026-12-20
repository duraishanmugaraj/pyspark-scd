-- SCD Type 2: add a row per change.
-- One MERGE closes the old version and inserts the new one.

-- 1. One row per version. valid_to is exclusive, the open version ends on 9999-12-31.
--    On Databricks you can declare
--    customer_sk BIGINT GENERATED ALWAYS AS IDENTITY instead.
CREATE OR REPLACE TABLE dim_customer_scd2 (
  customer_sk BIGINT,
  customer_id INT,
  name        STRING,
  city        STRING,
  segment     STRING,
  valid_from  DATE,
  valid_to    DATE,
  is_current  BOOLEAN
) USING DELTA;

-- 2. First load (2024-01-01): every row is version 1.
INSERT INTO dim_customer_scd2
SELECT ROW_NUMBER() OVER (ORDER BY customer_id), customer_id, name, city, segment,
       DATE '2024-01-01', DATE '9999-12-31', true
FROM stg_customer_day1;

-- 3. Stage the 2024-02-01 snapshot. Changed rows appear twice:
--    a) merge_key = customer_id  matches the current row, so MERGE closes it
--    b) merge_key = NULL         never matches, so MERGE inserts the new version
CREATE OR REPLACE TEMP VIEW scd2_staged AS
SELECT customer_id AS merge_key, s.* FROM stg_customer_day2 s
UNION ALL
SELECT NULL AS merge_key, s.*
FROM stg_customer_day2 s
JOIN dim_customer_scd2 d ON d.customer_id = s.customer_id AND d.is_current
WHERE d.city IS DISTINCT FROM s.city OR d.segment IS DISTINCT FROM s.segment;

-- 4. Surrogate keys only need to be unique, so gaps are fine.
CREATE OR REPLACE TEMP VIEW scd2_source AS
SELECT st.*,
       (SELECT COALESCE(MAX(customer_sk), 0) FROM dim_customer_scd2)
         + ROW_NUMBER() OVER (ORDER BY customer_id, merge_key NULLS LAST) AS new_sk
FROM scd2_staged st;

MERGE INTO dim_customer_scd2 AS t
USING scd2_source AS u
ON t.customer_id = u.merge_key AND t.is_current
WHEN MATCHED AND (t.city    IS DISTINCT FROM u.city OR
                  t.segment IS DISTINCT FROM u.segment) THEN
  UPDATE SET valid_to = DATE '2024-02-01', is_current = false
WHEN NOT MATCHED THEN
  INSERT (customer_sk, customer_id, name, city, segment,
          valid_from, valid_to, is_current)
  VALUES (u.new_sk, u.customer_id, u.name, u.city, u.segment,
          DATE '2024-02-01', DATE '9999-12-31', true);

SELECT * FROM dim_customer_scd2 ORDER BY customer_id, valid_from;
