-- Follows one order through all services. See CorrelationId.
ALTER TABLE outbox ADD COLUMN correlation_id VARCHAR(64);
ALTER TABLE dead_letter ADD COLUMN correlation_id TEXT;
-- A timeout is not caused by a request or message, so the saga has to remember the ID.
ALTER TABLE order_saga ADD COLUMN correlation_id VARCHAR(64);
