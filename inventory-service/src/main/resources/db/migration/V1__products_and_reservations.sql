CREATE TABLE product (
    id    VARCHAR(64) PRIMARY KEY,
    name  VARCHAR(200)   NOT NULL,
    price NUMERIC(12, 2) NOT NULL CHECK (price >= 0)
);

-- Separate from product: stock changes on every order, product details rarely do.
CREATE TABLE stock (
    product_id VARCHAR(64) PRIMARY KEY REFERENCES product (id),
    available  INT    NOT NULL CHECK (available >= 0),  -- last line of defence against overselling
    version    BIGINT NOT NULL                          -- optimistic locking
);

-- One row per order. The primary key means an order can never reserve twice.
CREATE TABLE reservation (
    order_id      UUID PRIMARY KEY,
    status        VARCHAR(20) NOT NULL CHECK (status IN ('RESERVED', 'REJECTED')),
    reject_reason VARCHAR(255),
    created_at    TIMESTAMPTZ NOT NULL
);

CREATE TABLE reservation_item (
    order_id   UUID           NOT NULL REFERENCES reservation (order_id),
    product_id VARCHAR(64)    NOT NULL REFERENCES product (id),
    quantity   INT            NOT NULL CHECK (quantity > 0),
    unit_price NUMERIC(12, 2) NOT NULL,
    PRIMARY KEY (order_id, product_id)
);
