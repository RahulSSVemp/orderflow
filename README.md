# Orderflow

An order processing system in Java 21 and Spring Boot: an orchestrated saga over Kafka, where each
service owns its own Postgres schema.

**Status: phase (a) of four.** Orders reserve stock and are then confirmed. Payment, the outbox,
retries, dead-letter handling, timeouts and caching come in later phases.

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

## Test it

```bash
mvn -T 2 clean verify
```

Tests start their own Postgres and Kafka with Testcontainers, so Compose does not need to be running.
The end-to-end tests run the packaged jars as separate processes.

## Known gap in this phase

Messages are sent to Kafka right after the database commit. A crash between the two loses the message
and the order stays `PENDING`. Phase (c) closes this gap with a transactional outbox.

To stop: `docker compose down`. Add `-v` to delete the data too.
