# Orderflow

An order processing system in Java 21 and Spring Boot: an orchestrated saga over Kafka, where each
service owns its own Postgres schema.

**Status: phase (c) of four.** Orders reserve stock, charge a payment and are then confirmed. If the
payment is declined or gets no answer, the steps are undone and the order is cancelled. Messages go
through a transactional outbox, failed ones are retried and then kept as dead letters, and repeated
requests and messages are handled once. Caching and the load tests come in phase (d).

## Run it

You need JDK 21, Maven and Docker.

```bash
docker compose up -d --wait
mvn package -DskipTests
```

Postgres is on port 5433 and Kafka on 9092. Start each service in its own terminal. `java -version` must say 21:

```bash
java -jar inventory-service/target/inventory-service.jar
```

```bash
java -jar payment-service/target/payment-service.jar
```

```bash
java -jar order-service/target/order-service.jar
```

## Try it

Create a product with 5 in stock:

```bash
curl -i localhost:8082/products -H 'Content-Type: application/json' -d '{"id":"keyboard","name":"Keyboard","price":49.99,"initialStock":5}'
```

Order two. This returns `202` and status `PENDING`, because stock is reserved in the background:

```bash
curl -i localhost:8081/orders -H 'Idempotency-Key: order-1' -H 'Content-Type: application/json' -d '{"customerId":"customer-1","items":[{"productId":"keyboard","quantity":2}]}'
```

Run the same command again and you get the same order back. With the same key but a different body you
get `422`. For a new order, use a new key.

View the order, using the `Location` header from the previous response. It is now `CONFIRMED`:

```bash
curl localhost:8081/orders/<order-id>
```

Check the stock:

```bash
curl localhost:8082/products/keyboard/stock
```

Order more than is left, and the order becomes `CANCELLED` with a reason.

Now make payments fail, and order one more:

```bash
curl -X PUT localhost:8083/mock-provider -H 'Content-Type: application/json' -d '{"mode":"DECLINE","delayMs":0}'
```

The order becomes `CANCELLED` and the stock goes back to what it was. The mock provider's modes are:

| Mode | What it simulates |
|---|---|
| `APPROVE` | The charge works |
| `DECLINE` | The provider says no. This is an answer, so it is not retried |
| `ERROR` | The provider is down and nothing is charged |
| `LOST_RESPONSE` | The charge works, but the answer is lost. The retry must not charge twice |

`delayMs` (0 to 60000) makes every provider call slow.

## Test it

```bash
mvn -T 2 clean verify
```

Tests start their own Postgres and Kafka with Testcontainers, so Compose does not need to be running.
The end-to-end tests run the packaged jars as separate processes.

## When things go wrong

Every service lists the messages it could not handle, and can replay one after the cause is fixed:

```bash
curl localhost:8083/dead-letters
```

```bash
curl -i -X POST localhost:8083/dead-letters/1/replay
```

To see it, set the mock provider to `ERROR` and create an order. The charge is retried after 1, 2 and
4 seconds and then becomes a dead letter. Set the mode back to `APPROVE` and replay it. If you do that
within 30 seconds the order is confirmed. After that the saga has timed out and cancels the order, and
a replay charges nothing.

If undoing a step keeps failing, the saga stops asking and is flagged for a person:

```bash
docker compose exec postgres psql -U postgres -d orderflow -c "SELECT order_id, state, failure_reason FROM orders.order_saga WHERE needs_attention"
```

## Known limitations so far

- The order, dead-letter and mock-provider endpoints have no authentication.
- Sent outbox rows and processed message IDs are never deleted. A real system would clean them up.
- The outbox is polled every 200 ms, which adds a short delay to every step.

To stop: `docker compose down`. Add `-v` to delete the data too.
