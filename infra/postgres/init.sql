-- One database, one schema and one login per service.
-- A login owns only its own schema, so Postgres itself blocks cross-service access.
-- Passwords are for local development only.

CREATE ROLE orders_app    LOGIN PASSWORD 'orders_app';
CREATE ROLE inventory_app LOGIN PASSWORD 'inventory_app';
CREATE ROLE payment_app   LOGIN PASSWORD 'payment_app';

CREATE SCHEMA orders    AUTHORIZATION orders_app;
CREATE SCHEMA inventory AUTHORIZATION inventory_app;
CREATE SCHEMA payment   AUTHORIZATION payment_app;

ALTER ROLE orders_app    SET search_path = orders;
ALTER ROLE inventory_app SET search_path = inventory;
ALTER ROLE payment_app   SET search_path = payment;
