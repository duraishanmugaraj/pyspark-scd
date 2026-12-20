-- Facts meet Type 2: stamp each order with the customer version valid
-- on the order date, then compare "as it was" with "as it is now".
-- Run 03_scd_type2.sql first.

CREATE OR REPLACE TABLE fact_orders USING DELTA AS
SELECT o.order_id, o.order_date, o.amount, d.customer_sk
FROM stg_orders o
LEFT JOIN dim_customer_scd2 d
  ON  d.customer_id = o.customer_id
  AND o.order_date >= d.valid_from
  AND o.order_date <  d.valid_to;

-- As it was: join on the surrogate key. Asha's January order stays in Chennai.
SELECT d.city, SUM(f.amount) AS revenue
FROM fact_orders f
JOIN dim_customer_scd2 d ON d.customer_sk = f.customer_sk
GROUP BY d.city ORDER BY d.city;

-- As it is now: hop to the current version via the natural key.
-- All of Asha's orders move to Bengaluru.
SELECT cur.city, SUM(f.amount) AS revenue
FROM fact_orders f
JOIN dim_customer_scd2 v   ON v.customer_sk = f.customer_sk
JOIN dim_customer_scd2 cur ON cur.customer_id = v.customer_id AND cur.is_current
GROUP BY cur.city ORDER BY cur.city;

-- What did customer 101 look like on 2024-01-20?
SELECT * FROM dim_customer_scd2
WHERE customer_id = 101
  AND DATE '2024-01-20' >= valid_from AND DATE '2024-01-20' < valid_to;
