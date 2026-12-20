-- SCD Type 0: retain the original. Existing rows never change, new keys are added.

CREATE OR REPLACE TABLE dim_customer_scd0 USING DELTA AS
SELECT * FROM stg_customer_day1;

MERGE INTO dim_customer_scd0 AS t
USING stg_customer_day2 AS s
ON t.customer_id = s.customer_id
-- no WHEN MATCHED clause: a matched row is left alone
WHEN NOT MATCHED THEN INSERT *;

SELECT * FROM dim_customer_scd0 ORDER BY customer_id;
