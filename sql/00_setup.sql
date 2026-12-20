-- Sample data for every script in this folder. Run this first.
-- Spark SQL / Databricks. Temp views are enough for sources; targets are Delta tables.

-- Day 1: what the source system looked like on 2024-01-01
CREATE OR REPLACE TEMP VIEW stg_customer_day1 AS
SELECT * FROM VALUES
  (101, 'Asha',  'Chennai', 'Silver'),
  (102, 'Ravi',  'Mumbai',  'Gold'),
  (103, 'Meera', 'Delhi',   'Silver')
AS t(customer_id, name, city, segment);

-- Day 2: the 2024-02-01 snapshot. Asha moved, Ravi upgraded, Kabir is new.
CREATE OR REPLACE TEMP VIEW stg_customer_day2 AS
SELECT * FROM VALUES
  (101, 'Asha',  'Bengaluru', 'Silver'),
  (102, 'Ravi',  'Mumbai',    'Platinum'),
  (103, 'Meera', 'Delhi',     'Silver'),
  (104, 'Kabir', 'Pune',      'Bronze')
AS t(customer_id, name, city, segment);

-- CDC feed from the source database log. Arrival order is not commit order: trust lsn.
CREATE OR REPLACE TEMP VIEW cdc_customer_events AS
SELECT op, customer_id, name, city, segment,
       CAST(ts AS TIMESTAMP) AS ts, CAST(lsn AS BIGINT) AS lsn
FROM VALUES
  ('c', 101, 'Asha',  'Chennai',   'Silver',   '2024-01-01 09:00:00', 1),
  ('c', 102, 'Ravi',  'Mumbai',    'Gold',     '2024-01-01 09:05:00', 2),
  ('c', 103, 'Meera', 'Delhi',     'Silver',   '2024-01-01 09:10:00', 3),
  ('u', 101, 'Asha',  'Hyderabad', 'Silver',   '2024-03-15 18:30:00', 8),
  ('u', 101, 'Asha',  'Bengaluru', 'Silver',   '2024-02-01 10:00:00', 4),
  ('u', 102, 'Ravi',  'Mumbai',    'Platinum', '2024-02-01 11:00:00', 5),
  ('c', 104, 'Kabir', 'Pune',      'Bronze',   '2024-02-01 12:00:00', 6),
  ('d', 103, NULL,    NULL,        NULL,       '2024-02-20 08:00:00', 7)
AS t(op, customer_id, name, city, segment, ts, lsn);

-- Orders fact source
CREATE OR REPLACE TEMP VIEW stg_orders AS
SELECT order_id, customer_id,
       CAST(order_date AS DATE) AS order_date, CAST(amount AS DOUBLE) AS amount
FROM VALUES
  (1, 101, '2024-01-15', 1200),
  (2, 101, '2024-02-10', 800),
  (3, 102, '2024-01-20', 5000),
  (4, 102, '2024-02-05', 7000),
  (5, 104, '2024-02-12', 300)
AS t(order_id, customer_id, order_date, amount);
