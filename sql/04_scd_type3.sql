-- SCD Type 3: add a column for the previous value. Only one step of history.

CREATE OR REPLACE TABLE dim_customer_scd3 USING DELTA AS
SELECT customer_id, name, city, segment,
       CAST(NULL AS STRING) AS previous_city,
       CAST(NULL AS DATE)   AS city_changed_on
FROM stg_customer_day1;

MERGE INTO dim_customer_scd3 AS t
USING stg_customer_day2 AS s
ON t.customer_id = s.customer_id
-- every right-hand side reads the row as it was before the update,
-- so previous_city = t.city captures the old city.
WHEN MATCHED AND t.city IS DISTINCT FROM s.city THEN
  UPDATE SET previous_city   = t.city,
             city            = s.city,
             city_changed_on = DATE '2024-02-01',
             name            = s.name,
             segment         = s.segment
-- other columns are plain Type 1
WHEN MATCHED AND (t.name    IS DISTINCT FROM s.name OR
                  t.segment IS DISTINCT FROM s.segment) THEN
  UPDATE SET name = s.name, segment = s.segment
WHEN NOT MATCHED THEN
  INSERT (customer_id, name, city, segment, previous_city, city_changed_on)
  VALUES (s.customer_id, s.name, s.city, s.segment, NULL, NULL);

SELECT * FROM dim_customer_scd3 ORDER BY customer_id;
