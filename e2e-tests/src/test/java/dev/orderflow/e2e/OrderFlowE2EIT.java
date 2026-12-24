package dev.orderflow.e2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.orderflow.testsupport.Infrastructure;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.MediaType;
import org.springframework.web.client.RestClient;

/** All three services as real processes, talking through real Kafka and Postgres. */
class OrderFlowE2EIT {

    private static final ParameterizedTypeReference<Map<String, Object>> JSON_OBJECT =
            new ParameterizedTypeReference<>() {
            };

    // Shared by all tests because starting a service takes seconds. Each test uses its own product.
    private static final ServiceProcess orderService = new ServiceProcess("order-service");
    private static final ServiceProcess inventoryService = new ServiceProcess("inventory-service");
    private static final ServiceProcess paymentService = new ServiceProcess("payment-service");

    private final RestClient http = RestClient.create();

    /** Also brings back any service that an earlier test killed. */
    @BeforeEach
    void ensureServicesAreRunning() {
        CompletableFuture.allOf(
                CompletableFuture.runAsync(orderService::startIfStopped),
                CompletableFuture.runAsync(inventoryService::startIfStopped),
                CompletableFuture.runAsync(paymentService::startIfStopped)).join();
        setPaymentMode("APPROVE");
    }

    @AfterAll
    static void stopServices() {
        orderService.kill();
        inventoryService.kill();
        paymentService.kill();
    }

    @Test
    void orderIsConfirmedAndStockGoesDown() throws Exception {
        String product = createProduct(5);

        String orderId = createOrder(product, 2);

        Map<String, Object> order = awaitStatus(orderId, "CONFIRMED");
        assertThat(order.get("totalAmount")).isEqualTo(50.0);
        assertThat(availableStock(product)).isEqualTo(3);

        // The ID sent by the client reached every service: each one put it on its own messages.
        for (String schema : List.of("orders", "inventory", "payment")) {
            assertThat(sql("SELECT DISTINCT correlation_id FROM " + schema + ".outbox WHERE message_key = '"
                    + orderId + "'")).as(schema).isEqualTo("trace-" + product);
        }
    }

    @Test
    void hundredConcurrentOrdersForFortyItemsConfirmExactlyForty() throws Exception {
        String product = createProduct(40);
        List<String> orderIds = new ArrayList<>();

        try (var threads = Executors.newFixedThreadPool(100)) {
            Callable<String> order = () -> createOrder(product, 1);
            for (var result : threads.invokeAll(Collections.nCopies(100, order))) {
                orderIds.add(result.get());
            }
        }

        String ids = "('" + String.join("','", orderIds) + "')";
        String countByStatus = "SELECT status, count(*) FROM orders.orders WHERE id::text IN " + ids
                + " GROUP BY status ORDER BY status";
        await().atMost(Duration.ofSeconds(60)).until(() -> !sql(countByStatus).contains("PENDING"));

        assertThat(sql(countByStatus)).isEqualTo("CANCELLED|60\nCONFIRMED|40");
        assertThat(availableStock(product)).isZero();
        assertThat(sql("SELECT count(*) FROM payment.mock_provider_charge WHERE status = 'CHARGED'"
                + " AND idempotency_key IN " + ids)).isEqualTo("40");
    }

    @Test
    void orderIsCancelledWhenStockIsShort() {
        String product = createProduct(1);

        String orderId = createOrder(product, 2);

        Map<String, Object> order = awaitStatus(orderId, "CANCELLED");
        assertThat(order.get("cancellationReason")).isEqualTo("Not enough stock: " + product);
        assertThat(availableStock(product)).isEqualTo(1);
    }

    @Test
    void declinedPaymentCancelsTheOrderAndReturnsTheStock() {
        setPaymentMode("DECLINE");
        String product = createProduct(5);

        String orderId = createOrder(product, 2);

        Map<String, Object> order = awaitStatus(orderId, "CANCELLED");
        assertThat(order.get("cancellationReason")).isEqualTo("Payment declined");
        // A total proves the stock was reserved first: only the StockReserved reply carries prices.
        assertThat(order.get("totalAmount")).isEqualTo(50.0);
        assertThat(availableStock(product)).isEqualTo(5);
    }

    @Test
    void providerOutageIsUndoneAndALateReplayChargesNothing() throws Exception {
        setPaymentMode("ERROR");
        String product = createProduct(5);
        String orderId = createOrder(product, 2);

        // The charge fails, is retried, and ends up as a dead letter in payment-service.
        int deadLetter = await().atMost(Duration.ofSeconds(30))
                .until(() -> findDeadLetter(orderId), Objects::nonNull);
        assertThat(getOrder(orderId).get("status")).isEqualTo("PENDING");

        // The provider is back, but this order has waited too long.
        setPaymentMode("APPROVE");
        sql("UPDATE orders.order_saga SET deadline_at = now() WHERE order_id = '" + orderId + "'");
        assertThat(awaitStatus(orderId, "CANCELLED").get("cancellationReason")).isEqualTo("Payment timed out");
        assertThat(availableStock(product)).isEqualTo(5);

        // Replaying the old charge now must not take money for a cancelled order.
        http.post().uri(paymentService.url() + "/dead-letters/" + deadLetter + "/replay")
                .retrieve().toBodilessEntity();
        await().atMost(Duration.ofSeconds(20)).until(() -> sql(
                "SELECT count(*) FROM payment.outbox WHERE message_key = '" + orderId
                        + "' AND body LIKE '%PaymentCancelled%'").equals("2"));
        assertThat(sql("SELECT status FROM payment.mock_provider_charge WHERE idempotency_key = '" + orderId + "'"))
                .isEqualTo("CANCELLED");
        assertThat(getOrder(orderId).get("status")).isEqualTo("CANCELLED");
    }

    @Test
    void sagaContinuesWhenOrderServiceIsKilledWhileWaitingForAReply() throws Exception {
        String product = createProduct(5);

        // With inventory down, the order has to wait in RESERVING_STOCK.
        inventoryService.kill();
        String orderId = createOrder(product, 2);
        await().atMost(Duration.ofSeconds(10)).until(() -> unsentMessages(orderId).equals("0"));
        assertThat(getOrder(orderId).get("status")).isEqualTo("PENDING");

        // Kill order-service mid-saga. Inventory reserves the stock while order-service is dead.
        orderService.kill();
        inventoryService.startIfStopped();
        await().atMost(Duration.ofSeconds(30)).until(() -> availableStock(product) == 3);

        // The new process knows this order only from the database.
        orderService.startIfStopped();
        awaitStatus(orderId, "CONFIRMED");
        assertThat(availableStock(product)).isEqualTo(3);
    }

    /** The crash that lost messages before there was an outbox. */
    @Test
    void messageIsNotLostWhenOrderServiceIsKilledBetweenCommitAndSend() throws Exception {
        String product = createProduct(5);
        var docker = Infrastructure.KAFKA.getDockerClient();
        String kafka = Infrastructure.KAFKA.getContainerId();
        String orderId;

        // With Kafka paused, the order is committed but its first message cannot be sent.
        docker.pauseContainerCmd(kafka).exec();
        try {
            orderId = createOrder(product, 2);
            orderService.kill();
            assertThat(unsentMessages(orderId)).isEqualTo("1");
        } finally {
            docker.unpauseContainerCmd(kafka).exec();
        }

        orderService.startIfStopped();
        awaitStatus(orderId, "CONFIRMED");
        assertThat(availableStock(product)).isEqualTo(3);
    }

    private String unsentMessages(String orderId) throws Exception {
        return sql("SELECT count(*) FROM orders.outbox WHERE message_key = '" + orderId
                + "' AND published_at IS NULL");
    }

    private Integer findDeadLetter(String orderId) {
        return http.get().uri(paymentService.url() + "/dead-letters").retrieve()
                .body(new ParameterizedTypeReference<List<Map<String, Object>>>() {
                }).stream()
                .filter(letter -> orderId.equals(letter.get("messageKey")))
                .map(letter -> (Integer) letter.get("id"))
                .findFirst().orElse(null);
    }

    private String sql(String statement) throws Exception {
        var result = Infrastructure.POSTGRES.execInContainer(
                "psql", "-U", Infrastructure.POSTGRES.getUsername(), "-d", "orderflow", "-tAc", statement);
        assertThat(result.getExitCode()).as(result.getStderr()).isZero();
        return result.getStdout().trim();
    }

    private void setPaymentMode(String mode) {
        http.put().uri(paymentService.url() + "/mock-provider").contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("mode", mode, "delayMs", 0)).retrieve().toBodilessEntity();
    }

    private String createProduct(int stock) {
        String id = "product-" + UUID.randomUUID();
        post(inventoryService.url() + "/products",
                Map.of("id", id, "name", "Test product", "price", "25.00", "initialStock", stock));
        return id;
    }

    private String createOrder(String productId, int quantity) {
        return (String) http.post().uri(orderService.url() + "/orders")
                .header("Idempotency-Key", UUID.randomUUID().toString())
                .header("X-Correlation-Id", "trace-" + productId)
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("customerId", "customer-1",
                        "items", List.of(Map.of("productId", productId, "quantity", quantity))))
                .retrieve().body(JSON_OBJECT).get("id");
    }

    private Map<String, Object> getOrder(String orderId) {
        return get(orderService.url() + "/orders/" + orderId);
    }

    private int availableStock(String productId) {
        return (int) get(inventoryService.url() + "/products/" + productId + "/stock").get("available");
    }

    private Map<String, Object> awaitStatus(String orderId, String status) {
        return await().atMost(Duration.ofSeconds(30))
                .until(() -> getOrder(orderId), order -> status.equals(order.get("status")));
    }

    private Map<String, Object> post(String url, Object body) {
        return http.post().uri(url).contentType(MediaType.APPLICATION_JSON).body(body)
                .retrieve().body(JSON_OBJECT);
    }

    private Map<String, Object> get(String url) {
        return http.get().uri(url).retrieve().body(JSON_OBJECT);
    }
}
