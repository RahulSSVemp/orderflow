-- Why the saga is being undone. Kept until the stock is released, then copied to the order.
ALTER TABLE order_saga ADD COLUMN failure_reason VARCHAR(255);
