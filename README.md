# Orderflow

An order processing system built from three Java services. An order reserves stock, charges a payment
and is then confirmed. If a step fails or gets no answer, the earlier steps are undone.

Java 21, Spring Boot 4, PostgreSQL, Kafka, Redis, Flyway, Testcontainers, Docker Compose.
Everything runs locally.

![An order whose payment timed out: the payment was cancelled, the stock released, and the order cancelled](docs/demo.jpg)

## Architecture

```mermaid
flowchart LR
    client([Web page])
    subgraph order[order-service :8081]
        saga[Saga orchestrator]
    end
    subgraph inventory[inventory-service :8082]
        reserve[Stock reservation]
    end
    subgraph payment[payment-service :8083]
        charge[Payment] --> provider[Mock provider]
    end
    client -->|REST| order
    client -->|REST| inventory
    client -->|REST| payment
    order -->|inventory.commands| inventory
    inventory -->|inventory.replies| order
    order -->|payment.commands| payment
    payment -->|payment.replies| order
    order --- odb[(orders schema)]
    inventory --- idb[(inventory schema)]
    payment --- pdb[(payment schema)]
    inventory --- redis[(Redis: product cache)]
```

- The services only talk through Kafka. Each topic has a dead-letter topic with the suffix `.dlt`.
- There is one Postgres database with a schema and a login per service. A login cannot read the other
  schemas, so the database itself enforces the boundary.
- Shared technical code (outbox, duplicate check, retries, error format) is in the `common` module.

## Run it

You need Docker, Maven and JDK 21.

```bash
mvn package -DskipTests
```

```bash
docker compose --profile apps up -d --build --wait
```

Then open **http://localhost:8080**.

To run the services from your IDE instead, start only Postgres (port 5433), Kafka and Redis with
`docker compose up -d --wait`.

Stop everything with `docker compose --profile apps down`. Add `-v` to delete the data too.

## Demo in the browser

Click **Add sample products** first. Then try these, in this order:

1. **Order something.** The map lights up as each service answers.
2. **Decline, then order.** The bottom row shows the stock being released and the order cancelled.
3. **Go offline, then order twice.** After the retries, both charges appear under *Failed messages*. Choose
   **Approve** and replay one within 30 seconds: it is confirmed. The other times out and is undone.
4. **Send 100 orders for 40 items.** Exactly 40 are confirmed.
5. **Send the same order twice.** Both requests return the same order.
6. **Stop a whole service**, order, and start it again within 30 seconds. The order still completes:

```bash
docker compose --profile apps stop payment-service
```

```bash
docker compose --profile apps start payment-service
```

The page is plain HTML, CSS and JavaScript in [web/public](web/public), without a framework or build step.
It asks the REST APIs for news a few times per second. nginx serves it and passes `/api/<service>/` on,
so the services need no CORS settings.

## Try it with curl

Create a product with 5 in stock:

```bash
curl -i localhost:8082/products -H 'Content-Type: application/json' -d '{"id":"keyboard","name":"Keyboard","price":49.99,"initialStock":5}'
```

Order two. The answer is `202` with status `PENDING`, because the work continues in the background:

```bash
curl -i localhost:8081/orders -H 'Idempotency-Key: order-1' -H 'X-Correlation-Id: demo-1' -H 'Content-Type: application/json' -d '{"customerId":"customer-1","items":[{"productId":"keyboard","quantity":2}]}'
```

Look at the order, with the ID from the previous answer. It is now `CONFIRMED`:

```bash
curl localhost:8081/orders/<order-id>
```

Look at the stock, and change the price:

```bash
curl localhost:8082/products/keyboard/stock
```

```bash
curl -X PUT localhost:8082/products/keyboard -H 'Content-Type: application/json' -d '{"name":"Keyboard","price":39.99}'
```

**Duplicate requests.** Send the order command again: you get the same order back, not a second one. The
same key with a different body gives `422`. Use a new key for each new order.

**Failed payments.** Change how the mock provider behaves, then create another order:

```bash
curl -X PUT localhost:8083/mock-provider -H 'Content-Type: application/json' -d '{"mode":"DECLINE","delayMs":0}'
```

| Mode | What it simulates | What happens to the order |
|---|---|---|
| `APPROVE` | The charge works | Confirmed |
| `DECLINE` | The provider says no | Stock released, order cancelled |
| `LOST_RESPONSE` | Charged, but the answer is lost | Retried without a second charge, then confirmed |
| `ERROR` | The provider is down | Retried, then a dead letter. Cancelled after the timeout |

`delayMs` (0 to 60000) makes each provider call slow.

**Dead letters.** With `ERROR`, the charge is retried after 1, 2 and 4 seconds and then becomes a dead
letter. List them, set the mode back to `APPROVE`, and replay one:

```bash
curl localhost:8083/dead-letters
```

```bash
curl -i -X POST localhost:8083/dead-letters/1/replay
```

Within the 30-second step timeout, the replay confirms the order. After it, the order has been
cancelled and the replay charges nothing.

**One order across all services.** Every log line is JSON and carries the correlation ID:

```bash
docker compose --profile apps logs | grep demo-1
```

## The saga

The orchestrator is one class,
[OrderSagaOrchestrator](order-service/src/main/java/dev/orderflow/order/saga/OrderSagaOrchestrator.java).
Its state is in Postgres, so it continues after a restart.

```mermaid
stateDiagram-v2
    [*] --> RESERVING_STOCK: order created
    RESERVING_STOCK --> CHARGING_PAYMENT: StockReserved
    RESERVING_STOCK --> CANCELLED: StockRejected
    RESERVING_STOCK --> RELEASING_STOCK: timeout
    CHARGING_PAYMENT --> COMPLETED: PaymentCharged
    CHARGING_PAYMENT --> RELEASING_STOCK: PaymentDeclined
    CHARGING_PAYMENT --> CANCELLING_PAYMENT: timeout
    CANCELLING_PAYMENT --> RELEASING_STOCK: PaymentCancelled
    CANCELLING_PAYMENT --> CANCELLING_PAYMENT: timeout, ask again
    RELEASING_STOCK --> RELEASING_STOCK: timeout, ask again
    RELEASING_STOCK --> CANCELLED: StockReleased
    COMPLETED --> [*]
    CANCELLED --> [*]
```

- The customer sees only `PENDING`, `CONFIRMED` or `CANCELLED`. An order becomes `CANCELLED` once
  everything is undone.
- A reply counts only in the state that waits for it. Late and repeated replies are ignored.
- After a timeout we cannot know whether the step happened, so it is undone either way. The undo
  commands also work when there is nothing to undo, and they block the original command if it arrives
  later.
- An undo that gets no answer is repeated 5 times, waiting longer each time. Then the saga is flagged:

```bash
docker compose exec postgres psql -U postgres -d orderflow -c "SELECT order_id, state, failure_reason FROM orders.order_saga WHERE needs_attention"
```

## Design decisions

**Orchestration instead of choreography.** The whole process can be read in one place. The cost is that
order-service knows about every step.

**Transactional outbox.** Saving an order and sending a message are two systems, and a crash between them
would lose the message. So the message is saved in the same transaction and sent afterwards. A poller
needs no extra infrastructure, but adds a short delay. Reading the database log with Debezium would scale
better and is more to operate.

**At-least-once delivery with idempotent handling.** Messages can arrive twice, so there are two checks:

- The message ID is inserted under a primary key, in the same transaction as the work. This stops the
  same message.
- The order ID is the primary key of the reservation and of the payment. This stops a new message that
  asks for the same thing, which happens when the saga asks again.

**Retries that block the partition.** While a message waits for its retry, the ones behind it wait too.
This keeps the messages of an order in sequence. Separate retry topics would not block, but can reorder.
A declined payment is an answer and is not retried. A provider outage is an error and is.

**Optimistic locking for stock.** Each stock row has a version, and an update fails if the version
changed in the meantime. The message is then tried again after 20 ms.

| Option | Good when | Cost |
|---|---|---|
| Optimistic (used here) | Orders rarely hit the same product at once | Wasted work and retries on a very popular product |
| Pessimistic (`SELECT ... FOR UPDATE`) | Many orders want the same product | Others wait while holding a connection, and lock order matters to avoid deadlocks |
| `UPDATE ... SET available = available - 1 WHERE available >= 1` | One simple counter | The rule moves from Java into SQL |

`CHECK (available >= 0)` alone is not enough. Two transactions can both read 5 and both write 4, which
never goes negative and still sells one item twice.

**A row lock for the saga.** Here the choice is the opposite: a reply and a timeout can arrive together,
the wait is very short, and the second one simply sees the new state.

**No transaction around the provider call.** A slow provider would hold a database connection the whole
time. The payment is saved as `PENDING`, the provider is called, and the result is saved. If the process
dies in between, the call is repeated with the same idempotency key.

**Cache-aside for product details.** Name and price are cached, stock never is, because it changes with
every order. An update commits first and then removes the entry. Entries also expire after 10 minutes,
which covers a failed removal and the rare case where a slow reader puts an old value back. Orders always
take the price from Postgres, so an old cache entry can never charge a wrong amount. If Redis is down,
reads use Postgres.

**Prices come from inventory-service.** It owns them, so they arrive with the `StockReserved` reply. Orders
can be accepted while inventory-service is down. The cost is that the total is unknown until then.

**A 10-second Kafka session timeout.** After a crash, Kafka keeps the dead consumer's partitions reserved
until this expires. The default of 45 seconds is longer than a saga step may take.

## Tests

```bash
mvn -T 2 clean verify
```

They need Docker, but not Compose. Each service is tested alone against real Postgres and Kafka. The
end-to-end tests run the three jars as separate processes, so they can really be killed.

| Requirement | Test |
|---|---|
| Happy path | `OrderFlowE2EIT.orderIsConfirmedAndStockGoesDown` |
| Payment failure is undone | `OrderFlowE2EIT.declinedPaymentCancelsTheOrderAndReturnsTheStock` |
| Duplicate requests | `OrderSagaIT.identicalRequestsAtTheSameTimeCreateOneOrder` |
| Duplicate messages | `sameMessageDeliveredTwiceIsHandledOnce` in inventory and payment, `OrderSagaIT.sameReplyDeliveredTwiceIsHandledOnce` |
| Dead letters and replay | `PaymentServiceIT.messageThatKeepsFailingBecomesADeadLetterAndCanBeReplayedOnce` |
| Provider outage, late replay | `OrderFlowE2EIT.providerOutageIsUndoneAndALateReplayChargesNothing` |
| Crash between commit and send | `OrderFlowE2EIT.messageIsNotLostWhenOrderServiceIsKilledBetweenCommitAndSend` |
| Restart in the middle of a saga | `OrderFlowE2EIT.sagaContinuesWhenOrderServiceIsKilledWhileWaitingForAReply` |
| 100 orders for 40 items | `OrderFlowE2EIT.hundredConcurrentOrdersForFortyItemsConfirmExactlyForty` |
| 100 threads on one stock row | `InventoryServiceIT.hundredParallelReservationsNeverOversell` |

Overselling is tested twice because Kafka hides the problem: with 3 partitions, at most 3 reservations
run at once. The second test calls the service directly and also checks that conflicts really happened.

## Known limitations

- There is no authentication, including on the dead-letter and mock-provider endpoints.
- There is one Kafka broker and one Postgres, so neither can fail over.
- Sent outbox rows and processed message IDs are never deleted.
- With several instances of a service, two outbox relays can send messages of one order out of order. The
  saga tolerates this, because undo commands block a late original.
- The price is fixed when stock is reserved, not when the customer orders.
- Creating a product twice at the same moment gives one caller a `500` instead of a `409`.
- The web page has no automated tests. It polls instead of receiving updates, which is fine for a demo but
  not for many users.
- There are no metrics or dashboards, and no performance measurements have been made.
