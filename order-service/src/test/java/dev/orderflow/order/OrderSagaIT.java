package dev.orderflow.order;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import dev.orderflow.common.kafka.Topics;
import dev.orderflow.common.messages.InventoryCommand.Item;
import dev.orderflow.common.messages.InventoryCommand.ReserveStock;
import dev.orderflow.common.messages.InventoryReply;
import dev.orderflow.common.messages.InventoryReply.PricedItem;
import dev.orderflow.common.messages.InventoryReply.StockRejected;
import dev.orderflow.common.messages.InventoryReply.StockReserved;
import dev.orderflow.order.api.CreateOrderRequest;
import dev.orderflow.order.api.OrderResponse;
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

/** Real order-service, Postgres and Kafka. The test plays the part of inventory-service. */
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

        ReserveStock command = kafka.awaitMessages(
                Topics.INVENTORY_COMMANDS, order.id(), ReserveStock.class, 1).getFirst();
        assertThat(command.items()).containsExactly(new Item("keyboard", 2));
    }

    @Test
    void orderIsConfirmedWithTotalWhenStockIsReserved() {
        OrderResponse order = createOrder(
                new CreateOrderRequest.Item("keyboard", 2), new CreateOrderRequest.Item("mouse", 1));

        reply(stockReserved(order));

        OrderResponse confirmed = awaitStatus(order.id(), OrderStatus.CONFIRMED);
        assertThat(confirmed.totalAmount()).isEqualByComparingTo("119.99"); // 2 x 49.99 + 20.01
        assertThat(confirmed.items().getFirst().unitPrice()).isEqualByComparingTo("49.99");
        assertThat(sagaState(order.id())).isEqualTo("COMPLETED");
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
