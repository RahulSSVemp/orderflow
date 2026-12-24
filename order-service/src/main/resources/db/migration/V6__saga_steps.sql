-- Every state a saga has been in, so the path of an order can be shown afterwards.
CREATE TABLE order_saga_step (
    order_id   UUID        NOT NULL REFERENCES order_saga (order_id),
    step_no    INT         NOT NULL,
    state      VARCHAR(30) NOT NULL,
    entered_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (order_id, step_no)
);

-- For older orders only the latest state is known.
INSERT INTO order_saga_step (order_id, step_no, state, entered_at)
SELECT order_id, 0, state, updated_at FROM order_saga;

CREATE INDEX orders_created_at ON orders (created_at);
