-- Serving tables: queries to see current reality .
--   docker compose exec -T postgres psql -U turant -d turant -f - < docs/serving-queries.sql
-- or paste them into an interactive session:
--   docker compose exec postgres psql -U turant -d turant
-- Times print in the session's time zone; SET TIME ZONE 'Asia/Kolkata'; for IST.

-- The console header: one row per store.
SELECT store_id, open_orders, at_risk, oldest_open_breach_at, max_event_at,
       now() - max_event_at AS data_age
FROM serving.store_health;

-- Open orders for DEL-07, longest in their stage first.
SELECT right(order_id, 6) AS ord, stage, stage_since, now() - stage_since AS in_stage,
    open_alert_type, pending_lines
FROM serving.live_order_state
WHERE store_id = 'DEL-07' AND stage NOT IN ('handed_over', 'cancelled')
ORDER BY stage_since;

-- Open alerts, oldest breach first.
SELECT right(order_id, 6) AS ord, alert_type, breached_at, detail
FROM serving.alerts
WHERE resolved_at IS NULL
ORDER BY breached_at;

-- After a run: compare with OpsReconcileDemo B ("final stages").
SELECT count(*) AS rows, count(DISTINCT order_id) AS orders FROM serving.live_order_state;
SELECT stage, count(*) FROM serving.live_order_state GROUP BY 1 ORDER BY 1;
SELECT alert_type, resolved_by FROM serving.alerts ORDER BY breached_at;