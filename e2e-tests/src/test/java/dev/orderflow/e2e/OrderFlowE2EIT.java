package dev.orderflow.e2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.MediaType;
import org.springframework.web.client.RestClient;

/** All three services as real processes, talking through real Kafka and Postgres. */
class OrderFlowE2EIT {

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
    void orderIsConfirmedAndStockGoesDown() {
        String product = createProduct(5);

        String orderId = createOrder(product, 2);

        Map<String, Object> order = awaitStatus(orderId, "CONFIRMED");
        assertThat(order.get("totalAmount")).isEqualTo(50.0);
        assertThat(availableStock(product)).isEqualTo(3);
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
    void sagaContinuesAfterOrderServiceIsKilled() {
        String product = createProduct(5);

        // With inventory down, the order has to wait in RESERVING_STOCK.
        inventoryService.kill();
        String orderId = createOrder(product, 2);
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
        return (String) post(orderService.url() + "/orders", Map.of(
                "customerId", "customer-1",
                "items", List.of(Map.of("productId", productId, "quantity", quantity)))).get("id");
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
                .retrieve().body(new ParameterizedTypeReference<>() {
                });
    }

    private Map<String, Object> get(String url) {
        return http.get().uri(url).retrieve().body(new ParameterizedTypeReference<>() {
        });
    }
}
