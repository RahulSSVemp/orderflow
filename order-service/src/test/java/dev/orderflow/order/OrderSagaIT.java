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
import java.util.List;
import java.util.UUID;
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
@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT)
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

        saga.onPaymentTimeout(order.id());

        assertThat(paymentCommands(order.id(), 2).getLast()).isEqualTo(new CancelPayment(order.id()));

        // The charge had worked after all, and its reply is late. It must not confirm the order.
        reply(new PaymentCharged(order.id()));
        reply(new PaymentCancelled(order.id()));

        assertThat(inventoryCommands(order.id(), 2).getLast()).isEqualTo(new ReleaseStock(order.id()));
        reply(new StockReleased(order.id()));

        OrderResponse cancelled = awaitStatus(order.id(), OrderStatus.CANCELLED);
        assertThat(cancelled.cancellationReason()).isEqualTo("Payment timed out");
    }

    @Test
    void timeoutAfterThePaymentWasChargedChangesNothing() {
        OrderResponse order = createOrder(new CreateOrderRequest.Item("keyboard", 1));
        reply(stockReserved(order));
        paymentCommands(order.id(), 1);
        reply(new PaymentCharged(order.id()));
        awaitStatus(order.id(), OrderStatus.CONFIRMED);

        saga.onPaymentTimeout(order.id());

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
    void invalidRequestsAreRejected() {
        assertBadRequest("{\"customerId\":\"c1\",\"items\":[]}");
        assertBadRequest("{\"customerId\":\"\",\"items\":[{\"productId\":\"keyboard\",\"quantity\":1}]}");
        assertBadRequest("{\"customerId\":\"c1\",\"items\":[{\"productId\":\"keyboard\",\"quantity\":0}]}");
        assertBadRequest("""
                {"customerId":"c1","items":[{"productId":"keyboard","quantity":1},
                                            {"productId":"keyboard","quantity":2}]}""");
    }

    @Test
    void unknownOrderReturns404() {
        http.get().uri("/orders/{id}", UUID.randomUUID()).exchange().expectStatus().isNotFound();
    }

    @Test
    void orderServiceCannotReadTheInventorySchema() {
        assertThatThrownBy(() -> jdbc.execute("CREATE TABLE inventory.not_allowed (id INT)"))
                .hasMessageContaining("permission denied for schema inventory");
    }

    private OrderResponse createOrder(CreateOrderRequest.Item... items) {
        return http.post().uri("/orders")
                .contentType(MediaType.APPLICATION_JSON)
                .body(new CreateOrderRequest("customer-1", List.of(items)))
                .exchange()
                .expectStatus().isAccepted()
                .expectBody(OrderResponse.class).returnResult().getResponseBody();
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
        http.post().uri("/orders").contentType(MediaType.APPLICATION_JSON).body(body)
                .exchange().expectStatus().isBadRequest();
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
        return jdbc.queryForObject("SELECT state FROM order_saga WHERE order_id = ?", String.class, orderId);
    }
}
