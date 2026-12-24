package dev.orderflow.order;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import dev.orderflow.common.kafka.Topics;
import dev.orderflow.common.messages.InventoryCommand;
import dev.orderflow.common.messages.InventoryCommand.Item;
import dev.orderflow.common.messages.InventoryCommand.ReleaseStock;
import dev.orderflow.common.messages.InventoryCommand.ReserveStock;
import dev.orderflow.common.messages.InventoryReply;
import dev.orderflow.common.messages.InventoryReply.PricedItem;
import dev.orderflow.common.messages.InventoryReply.StockRejected;
import dev.orderflow.common.messages.InventoryReply.StockReleased;
import dev.orderflow.common.messages.InventoryReply.StockReserved;
import dev.orderflow.common.messages.PaymentCommand;
import dev.orderflow.common.messages.PaymentCommand.CancelPayment;
import dev.orderflow.common.messages.PaymentCommand.ChargePayment;
import dev.orderflow.common.messages.PaymentReply;
import dev.orderflow.common.messages.PaymentReply.PaymentCancelled;
import dev.orderflow.common.messages.PaymentReply.PaymentCharged;
import dev.orderflow.common.messages.PaymentReply.PaymentDeclined;
import dev.orderflow.order.api.CreateOrderRequest;
import dev.orderflow.order.api.OrderResponse;
import dev.orderflow.order.saga.OrderSagaOrchestrator;
import dev.orderflow.testsupport.Infrastructure;
import dev.orderflow.testsupport.KafkaTestClient;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.client.RestTestClient;

/** Real order-service, Postgres and Kafka. The test plays inventory-service and payment-service. */
@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT, properties = {
        "orderflow.retry.initial-interval=100ms",
        "saga.check-interval=200ms",
        "saga.step-timeout=5m" // tests that need a timeout move the deadline instead of waiting
})
class OrderSagaIT {

    @DynamicPropertySource
    static void infrastructure(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", Infrastructure.POSTGRES::getJdbcUrl);
        registry.add("spring.kafka.bootstrap-servers", Infrastructure.KAFKA::getBootstrapServers);
    }

    @LocalServerPort
    int port;

    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    OrderSagaOrchestrator saga;

    RestTestClient http;
    KafkaTestClient kafka;

    @BeforeEach
    void setUp() {
        http = RestTestClient.bindToServer().baseUrl("http://localhost:" + port).build();
        kafka = new KafkaTestClient(Infrastructure.KAFKA.getBootstrapServers());
    }

    @Test
    void newOrderIsPendingAndAsksInventoryToReserveStock() {
        OrderResponse order = createOrder(new CreateOrderRequest.Item("keyboard", 2));

        assertThat(order.status()).isEqualTo(OrderStatus.PENDING);
        assertThat(order.totalAmount()).isNull();
        assertThat(sagaState(order.id())).isEqualTo("RESERVING_STOCK");

        ReserveStock command = (ReserveStock) inventoryCommands(order.id(), 1).getFirst();
        assertThat(command.items()).containsExactly(new Item("keyboard", 2));
    }

    @Test
    void orderIsConfirmedOnceStockIsReservedAndPaymentIsCharged() {
        OrderResponse order = createOrder(
                new CreateOrderRequest.Item("keyboard", 2), new CreateOrderRequest.Item("mouse", 1));

        reply(stockReserved(order));

        ChargePayment charge = (ChargePayment) paymentCommands(order.id(), 1).getFirst();
        assertThat(charge.amount()).isEqualByComparingTo("119.99"); // 2 x 49.99 + 20.01
        assertThat(getOrder(order.id()).status()).isEqualTo(OrderStatus.PENDING);

        reply(new PaymentCharged(order.id()));

        OrderResponse confirmed = awaitStatus(order.id(), OrderStatus.CONFIRMED);
        assertThat(confirmed.totalAmount()).isEqualByComparingTo("119.99");
        assertThat(confirmed.items().getFirst().unitPrice()).isEqualByComparingTo("49.99");
        assertThat(sagaState(order.id())).isEqualTo("COMPLETED");
    }

    @Test
    void declinedPaymentReleasesStockBeforeTheOrderIsCancelled() {
        OrderResponse order = createOrder(new CreateOrderRequest.Item("keyboard", 2));
        reply(stockReserved(order));
        paymentCommands(order.id(), 1);

        reply(new PaymentDeclined(order.id(), "Payment declined"));

        assertThat(inventoryCommands(order.id(), 2).getLast()).isEqualTo(new ReleaseStock(order.id()));
        assertThat(getOrder(order.id()).status()).isEqualTo(OrderStatus.PENDING);
        assertThat(sagaState(order.id())).isEqualTo("RELEASING_STOCK");

        reply(new StockReleased(order.id()));

        OrderResponse cancelled = awaitStatus(order.id(), OrderStatus.CANCELLED);
        assertThat(cancelled.cancellationReason()).isEqualTo("Payment declined");
    }

    @Test
    void timedOutPaymentIsCancelledBeforeStockIsReleased() {
        OrderResponse order = createOrder(new CreateOrderRequest.Item("keyboard", 2));
        reply(stockReserved(order));
        paymentCommands(order.id(), 1);

        expireDeadline(order.id());

        assertThat(paymentCommands(order.id(), 2).getLast()).isEqualTo(new CancelPayment(order.id()));

        // The charge had worked after all, and its reply is late. It must not confirm the order.
        reply(new PaymentCharged(order.id()));
        reply(new PaymentCancelled(order.id()));

        assertThat(inventoryCommands(order.id(), 2).getLast()).isEqualTo(new ReleaseStock(order.id()));
        reply(new StockReleased(order.id()));

        OrderResponse cancelled = awaitStatus(order.id(), OrderStatus.CANCELLED);
        assertThat(cancelled.cancellationReason()).isEqualTo("Payment timed out");

        // Every state is on record, in order.
        http.get().uri("/orders/{id}/saga", order.id()).exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.failureReason").isEqualTo("Payment timed out")
                .jsonPath("$.steps[*].state").isEqualTo(List.of("RESERVING_STOCK", "CHARGING_PAYMENT",
                        "CANCELLING_PAYMENT", "RELEASING_STOCK", "CANCELLED"));
    }

    @Test
    void timeoutAfterThePaymentWasChargedChangesNothing() {
        OrderResponse order = createOrder(new CreateOrderRequest.Item("keyboard", 1));
        reply(stockReserved(order));
        paymentCommands(order.id(), 1);
        reply(new PaymentCharged(order.id()));
        awaitStatus(order.id(), OrderStatus.CONFIRMED);

        saga.onTimeout(order.id());

        assertThat(sagaState(order.id())).isEqualTo("COMPLETED");
        assertThat(getOrder(order.id()).status()).isEqualTo(OrderStatus.CONFIRMED);
    }

    @Test
    void orderIsCancelledWithReasonWhenStockIsRejected() {
        OrderResponse order = createOrder(new CreateOrderRequest.Item("keyboard", 2));

        reply(new StockRejected(order.id(), "Not enough stock: keyboard"));

        OrderResponse cancelled = awaitStatus(order.id(), OrderStatus.CANCELLED);
        assertThat(cancelled.cancellationReason()).isEqualTo("Not enough stock: keyboard");
        assertThat(sagaState(order.id())).isEqualTo("CANCELLED");
    }

    @Test
    void replyThatArrivesAfterTheSagaFinishedIsIgnored() {
        OrderResponse order = createOrder(new CreateOrderRequest.Item("keyboard", 1));
        reply(new StockRejected(order.id(), "Not enough stock: keyboard"));
        awaitStatus(order.id(), OrderStatus.CANCELLED);

        reply(stockReserved(order));

        // Keep checking for a while: the late reply must not change the result.
        await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(5))
                .until(() -> getOrder(order.id()).status() == OrderStatus.CANCELLED);
    }

    @Test
    void timedOutReservationIsReleasedEvenThoughWeDoNotKnowIfItHappened() {
        OrderResponse order = createOrder(new CreateOrderRequest.Item("keyboard", 2));

        expireDeadline(order.id());

        assertThat(inventoryCommands(order.id(), 2).getLast()).isEqualTo(new ReleaseStock(order.id()));
        reply(stockReserved(order)); // late: must not start a payment
        reply(new StockReleased(order.id()));

        OrderResponse cancelled = awaitStatus(order.id(), OrderStatus.CANCELLED);
        assertThat(cancelled.cancellationReason()).isEqualTo("Stock reservation timed out");
        assertThat(outboxCount(order.id(), Topics.PAYMENT_COMMANDS)).isZero();
    }

    @Test
    void unansweredCompensationIsRepeatedThenFlaggedAndCanStillFinish() {
        OrderResponse order = createOrder(new CreateOrderRequest.Item("keyboard", 2));
        expireDeadline(order.id());
        await().until(() -> sagaState(order.id()).equals("RELEASING_STOCK"));

        for (int attempt = 1; attempt <= 5; attempt++) {
            int expected = attempt;
            expireDeadline(order.id());
            await().until(() -> sagaColumn(order.id(), "compensation_attempts", Integer.class) == expected);
        }
        assertThat(sagaColumn(order.id(), "needs_attention", Boolean.class)).isFalse();
        expireDeadline(order.id());
        await().until(() -> sagaColumn(order.id(), "needs_attention", Boolean.class));

        // One ReserveStock, the first ReleaseStock, and five repeats.
        assertThat(outboxCount(order.id(), Topics.INVENTORY_COMMANDS)).isEqualTo(7);

        reply(new StockReleased(order.id()));
        awaitStatus(order.id(), OrderStatus.CANCELLED);
        assertThat(sagaColumn(order.id(), "needs_attention", Boolean.class)).isFalse();
    }

    @Test
    void sameReplyDeliveredTwiceIsHandledOnce() {
        OrderResponse order = createOrder(new CreateOrderRequest.Item("keyboard", 2));
        String messageId = UUID.randomUUID().toString();

        kafka.send(Topics.INVENTORY_REPLIES, order.id(), messageId, stockReserved(order));
        kafka.send(Topics.INVENTORY_REPLIES, order.id(), messageId, stockReserved(order));
        reply(new PaymentCharged(order.id()));
        paymentCommands(order.id(), 1);

        assertThat(outboxCount(order.id(), Topics.PAYMENT_COMMANDS)).isEqualTo(1);
    }

    @Test
    void orderIsAcceptedWhileKafkaIsDownAndContinuesWhenItIsBack() {
        var docker = Infrastructure.KAFKA.getDockerClient();
        String kafkaContainer = Infrastructure.KAFKA.getContainerId();
        OrderResponse order;

        docker.pauseContainerCmd(kafkaContainer).exec();
        try {
            order = createOrder(new CreateOrderRequest.Item("keyboard", 2));
            assertThat(unpublishedCount(order.id())).isEqualTo(1);
        } finally {
            docker.unpauseContainerCmd(kafkaContainer).exec();
        }

        assertThat(inventoryCommands(order.id(), 1).getFirst()).isInstanceOf(ReserveStock.class);
        await().until(() -> unpublishedCount(order.id()) == 0);
    }

    @Test
    void repeatedRequestReturnsTheSameOrder() {
        String key = UUID.randomUUID().toString();
        CreateOrderRequest request = request(new CreateOrderRequest.Item("keyboard", 2));

        OrderResponse first = createOrder(key, request);
        OrderResponse second = createOrder(key, request);

        assertThat(second.id()).isEqualTo(first.id());
        assertThat(outboxCount(first.id(), Topics.INVENTORY_COMMANDS)).isEqualTo(1);
    }

    @Test
    void identicalRequestsAtTheSameTimeCreateOneOrder() throws Exception {
        String key = UUID.randomUUID().toString();
        CreateOrderRequest request = request(new CreateOrderRequest.Item("keyboard", 2));
        List<Callable<UUID>> calls = Collections.nCopies(20, () -> createOrder(key, request).id());

        Set<UUID> orderIds = new HashSet<>();
        try (var threads = Executors.newFixedThreadPool(20)) {
            for (var result : threads.invokeAll(calls)) {
                orderIds.add(result.get());
            }
        }

        assertThat(orderIds).hasSize(1);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM orders WHERE idempotency_key = ?", Integer.class, key))
                .isEqualTo(1);
    }

    @Test
    void sameKeyForADifferentRequestIsRefused() {
        String key = UUID.randomUUID().toString();
        createOrder(key, request(new CreateOrderRequest.Item("keyboard", 2)));

        post(key, request(new CreateOrderRequest.Item("keyboard", 3))).expectStatus().isEqualTo(422);
    }

    @Test
    void idempotencyKeyIsRequired() {
        http.post().uri("/orders").contentType(MediaType.APPLICATION_JSON)
                .body(request(new CreateOrderRequest.Item("keyboard", 2)))
                .exchange().expectStatus().isBadRequest();
        post(" ", request(new CreateOrderRequest.Item("keyboard", 2))).expectStatus().isBadRequest();
    }

    @Test
    void invalidRequestsAreRejected() {
        assertBadRequest("{\"customerId\":\"c1\",\"items\":[]}");
        assertBadRequest("{\"customerId\":\"\",\"items\":[{\"productId\":\"keyboard\",\"quantity\":1}]}");
        assertBadRequest("{\"customerId\":\"c1\",\"items\":[{\"productId\":\"keyboard\",\"quantity\":0}]}");
        assertBadRequest("""
                {"customerId":"c1","items":[{"productId":"keyboard","quantity":1},
                                            {"productId":"keyboard","quantity":2}]}""");
    }

    @Test
    void errorsNameTheInvalidFieldsAndCarryTheCorrelationId() {
        http.post().uri("/orders")
                .header("Idempotency-Key", "any").header("X-Correlation-Id", "test-123")
                .contentType(MediaType.APPLICATION_JSON)
                .body("{\"customerId\":\"\",\"items\":[{\"productId\":\"keyboard\",\"quantity\":1}]}")
                .exchange()
                .expectStatus().isBadRequest()
                .expectHeader().valueEquals("X-Correlation-Id", "test-123")
                .expectBody()
                .jsonPath("$.status").isEqualTo(400)
                .jsonPath("$.errors[0].field").isEqualTo("customerId")
                .jsonPath("$.correlationId").isEqualTo("test-123");
    }

    @Test
    void unsafeCorrelationIdIsReplaced() {
        http.get().uri("/orders/{id}", UUID.randomUUID()).header("X-Correlation-Id", "bad id {}")
                .exchange()
                .expectHeader().value("X-Correlation-Id", id -> assertThat(UUID.fromString(id)).isNotNull());
    }

    @Test
    void messagesSentAfterATimeoutKeepTheCorrelationIdOfTheOrder() {
        OrderResponse order = createOrder(new CreateOrderRequest.Item("keyboard", 1));

        expireDeadline(order.id());
        inventoryCommands(order.id(), 2);

        List<String> ids = jdbc.queryForList(
                "SELECT correlation_id FROM outbox WHERE message_key = ?", String.class, order.id().toString());
        assertThat(ids).hasSize(2).doesNotContainNull();
        assertThat(ids.getFirst()).isEqualTo(ids.getLast());
    }

    @Test
    void ordersOfOneCustomerAreListedNewestFirst() {
        String customer = "customer-" + UUID.randomUUID();
        var items = List.of(new CreateOrderRequest.Item("keyboard", 1));
        UUID first = createOrder(UUID.randomUUID().toString(), new CreateOrderRequest(customer, items)).id();
        UUID second = createOrder(UUID.randomUUID().toString(), new CreateOrderRequest(customer, items)).id();

        http.get().uri("/orders?customerId={id}", customer).exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$[*].id").isEqualTo(List.of(second.toString(), first.toString()));
    }

    @Test
    void unknownOrderReturns404() {
        http.get().uri("/orders/{id}", UUID.randomUUID()).exchange().expectStatus().isNotFound();
        http.get().uri("/orders/{id}/saga", UUID.randomUUID()).exchange().expectStatus().isNotFound();
    }

    @Test
    void orderServiceCannotReadTheInventorySchema() {
        assertThatThrownBy(() -> jdbc.execute("CREATE TABLE inventory.not_allowed (id INT)"))
                .hasMessageContaining("permission denied for schema inventory");
    }

    private OrderResponse createOrder(CreateOrderRequest.Item... items) {
        return createOrder(UUID.randomUUID().toString(), request(items));
    }

    private OrderResponse createOrder(String idempotencyKey, CreateOrderRequest request) {
        return post(idempotencyKey, request)
                .expectStatus().isAccepted()
                .expectBody(OrderResponse.class).returnResult().getResponseBody();
    }

    private RestTestClient.ResponseSpec post(String idempotencyKey, Object body) {
        return http.post().uri("/orders")
                .header("Idempotency-Key", idempotencyKey)
                .contentType(MediaType.APPLICATION_JSON)
                .body(body)
                .exchange();
    }

    private CreateOrderRequest request(CreateOrderRequest.Item... items) {
        return new CreateOrderRequest("customer-1", List.of(items));
    }

    private OrderResponse getOrder(UUID orderId) {
        return http.get().uri("/orders/{id}", orderId).exchange()
                .expectStatus().isOk()
                .expectBody(OrderResponse.class).returnResult().getResponseBody();
    }

    private OrderResponse awaitStatus(UUID orderId, OrderStatus status) {
        return await().atMost(Duration.ofSeconds(20))
                .until(() -> getOrder(orderId), order -> order.status() == status);
    }

    private void assertBadRequest(String body) {
        post(UUID.randomUUID().toString(), body).expectStatus().isBadRequest();
    }

    private void reply(InventoryReply reply) {
        kafka.send(Topics.INVENTORY_REPLIES, reply.orderId(), reply);
    }

    private void reply(PaymentReply reply) {
        kafka.send(Topics.PAYMENT_REPLIES, reply.orderId(), reply);
    }

    private List<InventoryCommand> inventoryCommands(UUID orderId, int count) {
        return kafka.awaitMessages(Topics.INVENTORY_COMMANDS, orderId, InventoryCommand.class, count);
    }

    private List<PaymentCommand> paymentCommands(UUID orderId, int count) {
        return kafka.awaitMessages(Topics.PAYMENT_COMMANDS, orderId, PaymentCommand.class, count);
    }

    private StockReserved stockReserved(OrderResponse order) {
        return new StockReserved(order.id(), order.items().stream()
                .map(item -> new PricedItem(item.productId(), item.quantity(),
                        new BigDecimal(item.productId().equals("keyboard") ? "49.99" : "20.01")))
                .toList());
    }

    private String sagaState(UUID orderId) {
        return sagaColumn(orderId, "state", String.class);
    }

    private <T> T sagaColumn(UUID orderId, String column, Class<T> type) {
        return jdbc.queryForObject("SELECT " + column + " FROM order_saga WHERE order_id = ?", type, orderId);
    }

    /** Lets the real scheduler find the saga overdue, without waiting for the timeout. */
    private void expireDeadline(UUID orderId) {
        jdbc.update("UPDATE order_saga SET deadline_at = now() - interval '1 second' WHERE order_id = ?", orderId);
    }

    private int outboxCount(UUID orderId, String topic) {
        return jdbc.queryForObject("SELECT count(*) FROM outbox WHERE message_key = ? AND topic = ?",
                Integer.class, orderId.toString(), topic);
    }

    private int unpublishedCount(UUID orderId) {
        return jdbc.queryForObject("SELECT count(*) FROM outbox WHERE message_key = ? AND published_at IS NULL",
                Integer.class, orderId.toString());
    }
}
