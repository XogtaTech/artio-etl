-- The source table, written by Spark 3.3.2 + Iceberg 1.3.0 (Iceberg's Java
-- writer) through the Hive Metastore: format v2, partitioned by day and by a
-- bucket, merge-on-read so the change below leaves position deletes for
-- artio-etl to apply.
CREATE DATABASE IF NOT EXISTS cdp LOCATION 'file:///warehouse/cdp.db';
CREATE TABLE cdp.src_orders (
  order_id BIGINT, cust_id INT, amount DECIMAL(12,2), placed_at TIMESTAMP,
  note STRING, day DATE)
USING iceberg
PARTITIONED BY (days(placed_at), bucket(4, cust_id))
TBLPROPERTIES ('format-version' = '2', 'write.update.mode' = 'merge-on-read',
  'write.delete.mode' = 'merge-on-read');
INSERT INTO cdp.src_orders VALUES
  (1, 10, 1234.56, TIMESTAMP '2026-12-18 06:30:00', 'new', DATE '2026-12-18'),
  (2, 20, -98.70, TIMESTAMP '2026-12-18 07:00:00', 'Zoë', DATE '2026-12-18'),
  (3, 30, 0.00, TIMESTAMP '2026-12-19 08:00:00', NULL, DATE '2026-12-19'),
  (4, 40, 9999999999.99, TIMESTAMP '2026-12-19 09:00:00', 'big', DATE '2026-12-19');
