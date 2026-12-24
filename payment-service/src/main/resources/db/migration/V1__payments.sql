-- One row per order. The primary key means an order can never have two payments.
CREATE TABLE payment (
    order_id       UUID PRIMARY KEY,
    amount         NUMERIC(12, 2),             -- empty if CancelPayment arrived before ChargePayment
    status         VARCHAR(20) NOT NULL CHECK (status IN ('PENDING', 'CHARGED', 'DECLINED', 'CANCELLED')),
    decline_reason VARCHAR(255),
    created_at     TIMESTAMPTZ NOT NULL
);

-- Pretends to be the payment provider's own database. Only MockPaymentProvider touches it.
CREATE TABLE mock_provider_charge (
    idempotency_key VARCHAR(64) PRIMARY KEY,
    amount          NUMERIC(12, 2),
    status          VARCHAR(20) NOT NULL CHECK (status IN ('CHARGED', 'DECLINED', 'REFUNDED', 'CANCELLED'))
);
