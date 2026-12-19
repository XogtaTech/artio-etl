-- What Spark is asked about the table artio-etl wrote from cdp.accounts.
-- expected.tsv holds the answers: six rows, ids 1 to 6, the UTF-8 name, the
-- all-null row, the int32 and double extremes, two rows of the second load.
SELECT 'etl_accounts', count(*), sum(id),
  sum(CASE WHEN id = 4 AND name = 'Zoë' THEN 1 ELSE 0 END),
  sum(CASE WHEN id = 3 AND name IS NULL AND balance IS NULL THEN 1 ELSE 0 END),
  sum(CASE WHEN id = 5 AND qty = 2147483647 AND balance = 1e300 THEN 1 ELSE 0 END),
  sum(CASE WHEN load_date = DATE '2026-12-19' THEN 1 ELSE 0 END)
FROM cdp.etl_accounts;
