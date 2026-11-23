-- Serving tables: what the ops query pushes and the console's API reads (decisions §8).
-- Owned by the pipeline and disposable: rebuilt from the
-- checkpoint, Kafka replay and idempotent upserts, and truncated before any
-- run that starts on a new checkpoint.
--
-- Runs on the first start of an empty Postgres volume, after
-- 01-product-catalogue.sql (init scripts run in sorted name order). On an
-- existing volume, apply once:
--   docker compose exec -T postgres psql -U turant -d turant < infra/postgres/init/02-serving.sql
-- IF NOT EXISTS makes a re-run harmless, but it does not compare: a table that
-- already exists with a different shape is left as it is. After changing a
-- table here, drop it first.
-- Open an interactive psql sessions
--  docker compose exec postgres psql -U turant -d turant
--  \dt serving.* lists the tables.
--  \d serving.live_order_state shows one table’s columns and constraints.
--  \q quits.
-- Times are timestamptz: stored as UTC, shown in the session's time zone.
-- No foreign key to product_catalogue: serving writes must not depend on
-- catalogue changes.

CREATE SCHEMA IF NOT EXISTS serving;

-- Grain: one row per order seen this run. Terminal orders stay, marked by
-- stage handed_over or cancelled; an order is open when its stage is neither.
CREATE TABLE IF NOT EXISTS serving.live_order_state (
                                                        order_id          TEXT         PRIMARY KEY,
                                                        store_id          TEXT         NOT NULL,
                                                        stage             TEXT         NOT NULL,   -- OrderModel.Stage
                                                        stage_since       TIMESTAMPTZ  NOT NULL,   -- event_ts of the event that entered the stage
                                                        picker_id         TEXT,
                                                        rider_id          TEXT,
                                                        pending_lines     JSONB        NOT NULL,   -- [{"line_id", "sku", "qty"}], pending only
                                                        open_alert_type   TEXT,                    -- set while an alert is open: the order is at risk
                                                        open_breached_at  TIMESTAMPTZ,
                                                        seq               BIGINT       NOT NULL,   -- per order, strictly increasing: the upsert guard
                                                        CONSTRAINT open_alert_complete CHECK ((open_alert_type IS NULL) = (open_breached_at IS NULL))
    );

-- Grain: one row per breach (alert_id = order_id:alert_type). Written at open,
-- completed at resolve; a resolved row is final.
CREATE TABLE IF NOT EXISTS serving.alerts (
                                              alert_id     TEXT         PRIMARY KEY,
                                              order_id     TEXT         NOT NULL,
                                              store_id     TEXT         NOT NULL,
                                              alert_type   TEXT         NOT NULL,        -- OrderModel.AlertType
                                              breached_at  TIMESTAMPTZ  NOT NULL,        -- the registered deadline
                                              resolved_at  TIMESTAMPTZ,                  -- event_ts of the event that resolved it
                                              resolved_by  TEXT,                         -- its event_type
                                              detail       TEXT         NOT NULL,        -- what the manager acts on, as at open
                                              CONSTRAINT resolve_complete CHECK ((resolved_at IS NULL) = (resolved_by IS NULL))
    );

-- Grain: one row per store, recomputed from live_order_state in every batch's
-- transaction. Timestamps, not durations: the console computes ages.
CREATE TABLE IF NOT EXISTS serving.store_health (
                                                    store_id               TEXT         PRIMARY KEY,
                                                    open_orders            INTEGER      NOT NULL,
                                                    at_risk                INTEGER      NOT NULL,
                                                    oldest_open_breach_at  TIMESTAMPTZ,              -- null when nothing is at risk
                                                    max_event_at           TIMESTAMPTZ  NOT NULL,    -- max(stage_since) over the store's rows
                                                    written_at             TIMESTAMPTZ  NOT NULL     -- processing time of the commit; measurement only
);