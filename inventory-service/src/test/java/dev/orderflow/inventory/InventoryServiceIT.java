package dev.orderflow.inventory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.orderflow.common.deadletter.DeadLetter;
import dev.orderflow.common.kafka.Topics;
import dev.orderflow.common.messages.InventoryCommand.Item;
import dev.orderflow.common.messages.InventoryCommand.ReleaseStock;
import dev.orderflow.common.messages.InventoryCommand.ReserveStock;
import dev.orderflow.common.messages.InventoryReply;
import dev.orderflow.common.messages.InventoryReply.StockRejected;
import dev.orderflow.common.messages.InventoryReply.StockReleased;
import dev.orderflow.common.messages.InventoryReply.StockReserved;
import dev.orderflow.inventory.product.ProductController.CreateProductRequest;
import dev.orderflow.inventory.product.ProductController.StockResponse;
import dev.orderflow.inventory.product.ProductController.UpdateProductRequest;
import dev.orderflow.inventory.product.ProductDetails;
import dev.orderflow.inventory.product.ProductWithStock;
import dev.orderflow.inventory.reservation.ReservationService;
import dev.orderflow.testsupport.Infrastructure;
import dev.orderflow.testsupport.KafkaTestClient;
import dev.orderflow.testsupport.RedisInfrastructure;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.client.RestTestClient;

/** Real inventory-service, Postgres and Kafka. The test plays the part of order-service. */
@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT, properties = "orderflow.retry.initial-interval=100ms")
class InventoryServiceIT {

    @DynamicPropertySource
    static void infrastructure(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", Infrastructure.POSTGRES::getJdbcUrl);
        registry.add("spring.data.redis.host", RedisInfrastructure.REDIS::getHost);
        registry.add("spring.data.redis.port", RedisInfrastructure.REDIS::getFirstMappedPort);
        registry.add("spring.kafka.bootstrap-servers", Infrastructure.KAFKA::getBootstrapServers);
    }

    @LocalServerPort
    int port;

    @Autowired
    ReservationService reservations;

    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    StringRedisTemplate redis;

    RestTestClient http;
    KafkaTestClient kafka;
    UUID orderId = UUID.randomUUID();

    @BeforeEach
    void setUp() {
        http = RestTestClient.bindToServer().baseUrl("http://localhost:" + port).build();
        kafka = new KafkaTestClient(Infrastructure.KAFKA.getBootstrapServers());
    }

    @Test
    void reservesStockAndRepliesWithPrices() {
        String keyboard = createProduct("49.99", 10);

        send(new Item(keyboard, 3));

        StockReserved reply = (StockReserved) awaitReplies(1).getFirst();
        assertThat(reply.items()).singleElement().satisfies(item -> {
            assertThat(item.quantity()).isEqualTo(3);
            assertThat(item.unitPrice()).isEqualByComparingTo("49.99");
        });
        assertThat(availableStock(keyboard)).isEqualTo(7);
    }

    @Test
    void rejectsTheWholeOrderWhenOneItemIsShort() {
        String plenty = createProduct("10.00", 10);
        String scarce = createProduct("10.00", 1);

        send(new Item(plenty, 2), new Item(scarce, 2));

        StockRejected reply = (StockRejected) awaitReplies(1).getFirst();
        assertThat(reply.reason()).isEqualTo("Not enough stock: " + scarce);
        assertThat(availableStock(plenty)).isEqualTo(10);
        assertThat(availableStock(scarce)).isEqualTo(1);
    }

    @Test
    void rejectsUnknownProduct() {
        send(new Item("does-not-exist", 1));

        StockRejected reply = (StockRejected) awaitReplies(1).getFirst();
        assertThat(reply.reason()).isEqualTo("Unknown product: does-not-exist");
    }

    @Test
    void askingAgainWithANewMessageRepeatsTheReplyButTakesStockOnce() {
        String keyboard = createProduct("49.99", 10);

        send(new Item(keyboard, 3));
        send(new Item(keyboard, 3));

        List<InventoryReply> replies = awaitReplies(2);
        assertThat(replies).allMatch(StockReserved.class::isInstance);
        assertThat(availableStock(keyboard)).isEqualTo(7);
    }

    @Test
    void sameMessageDeliveredTwiceIsHandledOnce() {
        String keyboard = createProduct("49.99", 10);
        ReserveStock command = new ReserveStock(orderId, List.of(new Item(keyboard, 3)));
        String messageId = UUID.randomUUID().toString();

        kafka.send(Topics.INVENTORY_COMMANDS, orderId, messageId, command);
        kafka.send(Topics.INVENTORY_COMMANDS, orderId, messageId, command);
        assertThat(awaitReplies(1)).hasSize(1);
        assertThat(availableStock(keyboard)).isEqualTo(7);

        // The release comes after both deliveries, so a second StockReserved would show up before it.
        sendRelease();
        assertThat(awaitReplies(2)).hasExactlyElementsOfTypes(StockReserved.class, StockReleased.class);
    }

    @Test
    void unreadableMessageBecomesADeadLetterAndDoesNotBlockTheNextOne() {
        String keyboard = createProduct("49.99", 10);

        kafka.sendText(Topics.INVENTORY_COMMANDS, orderId, "this is not JSON");
        send(new Item(keyboard, 3)); // same key, so the same partition, right behind it

        assertThat(awaitReplies(1).getFirst()).isInstanceOf(StockReserved.class);
        DeadLetter letter = await().atMost(Duration.ofSeconds(20)).until(this::findDeadLetter, Objects::nonNull);
        assertThat(letter.originalTopic()).isEqualTo(Topics.INVENTORY_COMMANDS);
        assertThat(letter.body()).isEqualTo("this is not JSON");
        assertThat(letter.error()).isNotBlank();
    }

    @Test
    void releaseGivesStockBackOnceEvenWhenDeliveredTwice() {
        String keyboard = createProduct("49.99", 10);
        send(new Item(keyboard, 3));

        sendRelease();
        sendRelease();

        List<InventoryReply> replies = awaitReplies(3);
        assertThat(replies.subList(1, 3)).allMatch(StockReleased.class::isInstance);
        assertThat(availableStock(keyboard)).isEqualTo(10);
    }

    @Test
    void releaseOfARejectedOrderDoesNotAddStock() {
        String scarce = createProduct("10.00", 1);
        send(new Item(scarce, 2));

        sendRelease();

        assertThat(awaitReplies(2).getLast()).isInstanceOf(StockReleased.class);
        assertThat(availableStock(scarce)).isEqualTo(1);
    }

    @Test
    void reserveThatArrivesAfterItsReleaseTakesNoStock() {
        String keyboard = createProduct("49.99", 10);

        sendRelease();
        send(new Item(keyboard, 3));

        assertThat(awaitReplies(2)).allMatch(StockReleased.class::isInstance);
        assertThat(availableStock(keyboard)).isEqualTo(10);
    }

    /**
     * Calls the service directly. Through Kafka at most three reservations run at once, one per
     * partition, which would hardly test the locking.
     */
    @Test
    void hundredParallelReservationsNeverOversell() throws Exception {
        String product = createProduct("10.00", 40);
        AtomicInteger conflicts = new AtomicInteger();
        Callable<Void> reserveOne = () -> {
            ReserveStock command = new ReserveStock(UUID.randomUUID(), List.of(new Item(product, 1)));
            while (true) {
                try {
                    reservations.reserve(command);
                    return null;
                } catch (OptimisticLockingFailureException e) {
                    conflicts.incrementAndGet(); // the Kafka listener would try again in the same way
                }
            }
        };

        try (var threads = Executors.newFixedThreadPool(100)) {
            for (var result : threads.invokeAll(Collections.nCopies(100, reserveOne))) {
                result.get();
            }
        }

        assertThat(jdbc.queryForObject("SELECT count(*) FROM reservation_item WHERE product_id = ?",
                Integer.class, product)).isEqualTo(40);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM reservation WHERE reject_reason = ?",
                Integer.class, "Not enough stock: " + product)).isEqualTo(60);
        assertThat(availableStock(product)).isZero();
        // Without conflicts the threads never really competed, and the test would prove nothing.
        assertThat(conflicts.get()).isPositive();
    }

    @Test
    void secondReadComesFromTheCacheAndAnUpdateRemovesIt() {
        String id = createProduct("10.00", 1);
        assertThat(getProduct(id).price()).isEqualByComparingTo("10.00");

        // Changed behind the service's back, so only a cached answer still has the old price.
        jdbc.update("UPDATE product SET price = 11 WHERE id = ?", id);
        assertThat(getProduct(id).price()).isEqualByComparingTo("10.00");
        assertThat(redis.getExpire("product:" + id)).isPositive();

        http.put().uri("/products/{id}", id).contentType(MediaType.APPLICATION_JSON)
                .body(new UpdateProductRequest("New name", new BigDecimal("12.00")))
                .exchange().expectStatus().isOk();
        assertThat(getProduct(id).price()).isEqualByComparingTo("12.00");
        assertThat(getProduct(id).name()).isEqualTo("New name");
    }

    @Test
    void productsCanBeReadAndUpdatedWhileRedisIsDown() {
        String id = createProduct("10.00", 1);
        var docker = RedisInfrastructure.REDIS.getDockerClient();
        String container = RedisInfrastructure.REDIS.getContainerId();

        docker.pauseContainerCmd(container).exec();
        try {
            assertThat(getProduct(id).price()).isEqualByComparingTo("10.00");
            http.put().uri("/products/{id}", id).contentType(MediaType.APPLICATION_JSON)
                    .body(new UpdateProductRequest("New name", new BigDecimal("12.00")))
                    .exchange().expectStatus().isOk();
            assertThat(getProduct(id).price()).isEqualByComparingTo("12.00");
        } finally {
            docker.unpauseContainerCmd(container).exec();
        }
    }

    @Test
    void productListIncludesTheStock() {
        String id = createProduct("10.00", 7);

        List<ProductWithStock> products = http.get().uri("/products").exchange()
                .expectStatus().isOk()
                .expectBody(new ParameterizedTypeReference<List<ProductWithStock>>() {
                }).returnResult().getResponseBody();

        assertThat(products).contains(new ProductWithStock(id, "Test product", new BigDecimal("10.00"), 7));
    }

    @Test
    void duplicateProductReturns409() {
        String id = createProduct("1.00", 1);
        http.post().uri("/products").contentType(MediaType.APPLICATION_JSON)
                .body(new CreateProductRequest(id, "Again", BigDecimal.ONE, 1))
                .exchange().expectStatus().isEqualTo(409);
    }

    private String createProduct(String price, int stock) {
        String id = "product-" + UUID.randomUUID();
        http.post().uri("/products").contentType(MediaType.APPLICATION_JSON)
                .body(new CreateProductRequest(id, "Test product", new BigDecimal(price), stock))
                .exchange().expectStatus().isCreated();
        return id;
    }

    private ProductDetails getProduct(String id) {
        return http.get().uri("/products/{id}", id).exchange()
                .expectStatus().isOk()
                .expectBody(ProductDetails.class).returnResult().getResponseBody();
    }

    private int availableStock(String productId) {
        return http.get().uri("/products/{id}/stock", productId).exchange()
                .expectStatus().isOk()
                .expectBody(StockResponse.class).returnResult().getResponseBody().available();
    }

    private void send(Item... items) {
        kafka.send(Topics.INVENTORY_COMMANDS, orderId, new ReserveStock(orderId, List.of(items)));
    }

    private DeadLetter findDeadLetter() {
        return http.get().uri("/dead-letters").exchange()
                .expectStatus().isOk()
                .expectBody(new ParameterizedTypeReference<List<DeadLetter>>() {
                }).returnResult().getResponseBody().stream()
                .filter(letter -> orderId.toString().equals(letter.messageKey()))
                .findFirst().orElse(null);
    }

    private void sendRelease() {
        kafka.send(Topics.INVENTORY_COMMANDS, orderId, new ReleaseStock(orderId));
    }

    private List<InventoryReply> awaitReplies(int count) {
        return kafka.awaitMessages(Topics.INVENTORY_REPLIES, orderId, InventoryReply.class, count);
    }
}
