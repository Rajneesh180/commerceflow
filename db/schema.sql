CREATE TABLE IF NOT EXISTS retail_event (
 event_id text PRIMARY KEY CHECK(length(event_id)=64), payload_hash text NOT NULL CHECK(length(payload_hash)=64),
 invoice text NOT NULL, sku text NOT NULL, occurred_at timestamp NOT NULL,
 quantity bigint NOT NULL, unit_price numeric NOT NULL,
 is_cancellation boolean NOT NULL
);
CREATE TABLE IF NOT EXISTS daily_ledger (
 day date PRIMARY KEY, line_count bigint NOT NULL, net_units bigint NOT NULL,
 net_value numeric NOT NULL, cancellation_lines bigint NOT NULL
);
CREATE TABLE IF NOT EXISTS outbox (
 event_id text PRIMARY KEY REFERENCES retail_event(event_id),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

ALTER TABLE outbox ADD COLUMN IF NOT EXISTS delivered_at timestamptz;
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox(event_id) WHERE delivered_at IS NULL;
CREATE TABLE IF NOT EXISTS consumer_receipt (
 event_id text PRIMARY KEY, payload jsonb NOT NULL
);
CREATE TABLE IF NOT EXISTS consumer_daily (LIKE daily_ledger INCLUDING ALL);
