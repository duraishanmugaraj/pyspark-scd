-- CDC, part 2: rebuild full Type 2 history straight from the change log.
-- Each event opens a version, the next event for the same key closes it,
-- and a delete closes the last version without opening a new one.

CREATE OR REPLACE TABLE dim_customer_history USING DELTA AS
SELECT xxhash64(customer_id, ts)                             AS customer_sk,
       customer_id, name, city, segment,
       ts                                                    AS valid_from,
       COALESCE(next_ts, TIMESTAMP '9999-12-31 00:00:00')    AS valid_to,
       next_ts IS NULL                                       AS is_current
FROM (
  SELECT *, LEAD(ts) OVER (PARTITION BY customer_id ORDER BY lsn) AS next_ts
  FROM cdc_customer_events
)
WHERE op != 'd';

SELECT customer_id, city, segment, valid_from, valid_to, is_current
FROM dim_customer_history ORDER BY customer_id, valid_from;

-- Your source is already a Delta table? Turn on its Change Data Feed and read changes
-- (_change_type = insert / update_preimage / update_postimage / delete):
--   ALTER TABLE customers SET TBLPROPERTIES (delta.enableChangeDataFeed = true)
--   SELECT * FROM table_changes('customers', 5)   -- every change since table version 5
