-- Between the two artio-etl runs: order 1 changes, as a merge-on-read update.
UPDATE cdp.src_orders SET note = 'shipped', placed_at = TIMESTAMP '2026-12-20 10:00:00'
WHERE order_id = 1;
