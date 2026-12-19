-- What each engine is asked about the tables artio-etl wrote. Integers and
-- labels only, so Spark SQL, Hive and Impala print the same text; expected.tsv holds
-- the answers.

-- etl_orders: the source appended twice (before and after the change).
SELECT 'etl_orders', count(*), sum(order_id),
  sum(CASE WHEN note = 'shipped' THEN 1 ELSE 0 END),
  sum(CASE WHEN note = 'Zoë' THEN 1 ELSE 0 END),
  CAST(sum(amount) * 100 AS BIGINT),
  sum(CASE WHEN note IS NULL THEN 1 ELSE 0 END),
  count(DISTINCT day),
  sum(CASE WHEN year(placed_at) = 2026 THEN 1 ELSE 0 END)
FROM cdp.etl_orders;

-- etl_dim: SCD2 history keyed on order_id, tracking note. Order 1 has two
-- versions, one closed; every other order one current version.
SELECT 'etl_dim', count(*), count(DISTINCT order_id),
  sum(CASE WHEN is_current THEN 1 ELSE 0 END),
  sum(CASE WHEN order_id = 1 AND is_current AND note = 'shipped' THEN 1 ELSE 0 END),
  sum(CASE WHEN order_id = 1 AND NOT is_current AND effective_to IS NOT NULL THEN 1 ELSE 0 END),
  CAST(sum(CASE WHEN is_current THEN amount ELSE 0 END) * 100 AS BIGINT)
FROM cdp.etl_dim;
