-- Idempotency: one order per customer and key. The hash shows whether a repeat is really the same request.
ALTER TABLE orders ADD COLUMN idempotency_key VARCHAR(100);
ALTER TABLE orders ADD COLUMN request_hash VARCHAR(64);
UPDATE orders SET idempotency_key = id::text, request_hash = '';   -- orders from before this migration
ALTER TABLE orders ALTER COLUMN idempotency_key SET NOT NULL;
ALTER TABLE orders ALTER COLUMN request_hash SET NOT NULL;
ALTER TABLE orders ADD CONSTRAINT orders_idempotency_key UNIQUE (customer_id, idempotency_key);

-- Timeouts: when the current step gives up waiting. Empty when the saga is not waiting for anything.
ALTER TABLE order_saga ADD COLUMN deadline_at TIMESTAMPTZ;
ALTER TABLE order_saga ADD COLUMN compensation_attempts INT NOT NULL DEFAULT 0;
ALTER TABLE order_saga ADD COLUMN needs_attention BOOLEAN NOT NULL DEFAULT false;
UPDATE order_saga SET deadline_at = now() WHERE state NOT IN ('COMPLETED', 'CANCELLED');
CREATE INDEX order_saga_deadline ON order_saga (deadline_at) WHERE deadline_at IS NOT NULL;
