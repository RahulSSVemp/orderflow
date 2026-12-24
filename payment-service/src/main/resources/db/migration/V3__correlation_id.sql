-- Follows one order through all services. See CorrelationId.
ALTER TABLE outbox ADD COLUMN correlation_id VARCHAR(64);
ALTER TABLE dead_letter ADD COLUMN correlation_id TEXT;
