# Orderflow

An order processing system in Java 21 and Spring Boot: an orchestrated saga over Kafka, where each
service owns its own Postgres schema.

**Status: phase (b) of four.** Orders reserve stock, charge a payment and are then confirmed. If the
payment is declined, the stock is released and the order is cancelled. The outbox, retries,
dead-letter handling, timeouts and caching come in later phases.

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
curl -i localhost:8081/orders -H 'Content-Type: application/json' -d '{"customerId":"customer-1","items":[{"productId":"keyboard","quantity":2}]}'
```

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

## Known gaps in this phase

Phase (c) closes all three:

- **Lost messages:** messages are sent to Kafka right after the database commit. A crash between the
  two loses the message and the order stays `PENDING`.
- **Provider down:** a failing message is tried 10 times without a pause and then skipped, so the
  order stays `PENDING` with its stock still reserved.
- **No timeouts:** the saga can cancel a payment that never got an answer (`CancelPayment`), but
  nothing triggers that yet. The tests call it directly.

To stop: `docker compose down`. Add `-v` to delete the data too.
