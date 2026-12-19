-- Hive reads every row back, through fetch tasks (no Tez), and the rows are
-- compared with hive-expected.tsv. Apache Hive 3.1.3 ships Tez 0.9, and
-- Iceberg's Hive reader needs Tez 0.10.1 or later to be told which columns a
-- query projects (tez.mrreader.config.update.properties); on 0.9 an
-- aggregate reads the wrong column and fails with ArrayIndexOutOfBounds, on a
-- table Iceberg's own Java writer made exactly as on these. A fetch task is
-- Iceberg's input format without Tez in between.
SET hive.fetch.task.conversion=more;
SELECT 'etl_orders', order_id, cust_id, amount, placed_at, note, day FROM cdp.etl_orders;
SELECT 'etl_dim', order_id, cust_id, amount, note, day, is_current, effective_to IS NULL FROM cdp.etl_dim;
