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
import dev.orderflow.testsupport.Infrastructure;
import dev.orderflow.testsupport.KafkaTestClient;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.client.RestTestClient;

/** Real inventory-service, Postgres and Kafka. The test plays the part of order-service. */
@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT, properties = "orderflow.retry.initial-interval=100ms")
class InventoryServiceIT {

    @DynamicPropertySource
    static void infrastructure(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", Infrastructure.POSTGRES::getJdbcUrl);
        registry.add("spring.kafka.bootstrap-servers", Infrastructure.KAFKA::getBootstrapServers);
    }

    @LocalServerPort
    int port;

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
