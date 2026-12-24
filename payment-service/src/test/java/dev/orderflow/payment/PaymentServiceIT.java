package dev.orderflow.payment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.orderflow.common.kafka.Topics;
import dev.orderflow.common.messages.PaymentCommand;
import dev.orderflow.common.messages.PaymentCommand.CancelPayment;
import dev.orderflow.common.messages.PaymentCommand.ChargePayment;
import dev.orderflow.common.messages.PaymentReply;
import dev.orderflow.common.messages.PaymentReply.PaymentCancelled;
import dev.orderflow.common.messages.PaymentReply.PaymentCharged;
import dev.orderflow.common.messages.PaymentReply.PaymentDeclined;
import dev.orderflow.payment.provider.MockPaymentProvider;
import dev.orderflow.payment.provider.MockProviderSettings;
import dev.orderflow.payment.provider.MockProviderSettings.Mode;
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
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.client.RestTestClient;

/** Real payment-service, Postgres and Kafka. The test plays the part of order-service. */
@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT)
class PaymentServiceIT {

    @DynamicPropertySource
    static void infrastructure(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", Infrastructure.POSTGRES::getJdbcUrl);
        registry.add("spring.kafka.bootstrap-servers", Infrastructure.KAFKA::getBootstrapServers);
    }

    @LocalServerPort
    int port;

    @Autowired
    MockPaymentProvider provider;

    @Autowired
    PaymentRepository payments;

    KafkaTestClient kafka;
    UUID orderId = UUID.randomUUID();

    @BeforeEach
    void setUp() {
        kafka = new KafkaTestClient(Infrastructure.KAFKA.getBootstrapServers());
        provider.setSettings(new MockProviderSettings(Mode.APPROVE, 0));
    }

    @Test
    void chargesThePayment() {
        send(charge());

        assertThat(awaitReplies(1)).containsExactly(new PaymentCharged(orderId));
        assertThat(providerStatus()).isEqualTo("CHARGED");
    }

    @Test
    void declineIsAnAnswerAndNotAnError() {
        provider.setSettings(new MockProviderSettings(Mode.DECLINE, 0));

        send(charge());

        assertThat(awaitReplies(1)).containsExactly(new PaymentDeclined(orderId, "Payment declined"));
    }

    @Test
    void repeatedCommandRepeatsTheFirstAnswer() {
        send(charge());
        awaitReplies(1);

        // Were the provider asked again as a new charge, it would now decline.
        provider.setSettings(new MockProviderSettings(Mode.DECLINE, 0));
        send(charge());

        assertThat(awaitReplies(2)).containsOnly(new PaymentCharged(orderId));
    }

    @Test
    void lostProviderResponseIsRetriedWithoutASecondCharge() {
        provider.setSettings(new MockProviderSettings(Mode.LOST_RESPONSE, 0));

        send(charge());

        // The first call charges and then fails. The retry uses the same key and gets that result.
        assertThat(awaitReplies(1)).containsExactly(new PaymentCharged(orderId));
        assertThat(providerStatus()).isEqualTo("CHARGED");
    }

    @Test
    void cancelRefundsAChargeThatHappened() {
        send(charge());

        send(new CancelPayment(orderId));
        send(new CancelPayment(orderId));

        assertThat(awaitReplies(3)).containsExactly(
                new PaymentCharged(orderId), new PaymentCancelled(orderId), new PaymentCancelled(orderId));
        assertThat(providerStatus()).isEqualTo("REFUNDED");
    }

    @Test
    void chargeThatArrivesAfterItsCancelIsNeverMade() {
        send(new CancelPayment(orderId));
        send(charge());

        assertThat(awaitReplies(2)).containsOnly(new PaymentCancelled(orderId));
        assertThat(providerStatus()).isEqualTo("CANCELLED");
    }

    @Test
    void paymentIsPendingWhileTheProviderIsSlow() {
        provider.setSettings(new MockProviderSettings(Mode.APPROVE, 2000));

        send(charge());

        await().atMost(Duration.ofSeconds(10)).until(() -> payments.findById(orderId)
                .filter(payment -> payment.getStatus() == PaymentStatus.PENDING).isPresent());
        assertThat(awaitReplies(1)).containsExactly(new PaymentCharged(orderId));
    }

    @Test
    void mockProviderCanBeChangedOverHttp() {
        RestTestClient http = RestTestClient.bindToServer().baseUrl("http://localhost:" + port).build();

        http.put().uri("/mock-provider").contentType(MediaType.APPLICATION_JSON)
                .body("{\"mode\":\"DECLINE\",\"delayMs\":10}").exchange().expectStatus().isOk();
        assertThat(provider.getSettings()).isEqualTo(new MockProviderSettings(Mode.DECLINE, 10));

        http.put().uri("/mock-provider").contentType(MediaType.APPLICATION_JSON)
                .body("{\"mode\":\"APPROVE\",\"delayMs\":-1}").exchange().expectStatus().isBadRequest();
    }

    private ChargePayment charge() {
        return new ChargePayment(orderId, new BigDecimal("99.98"));
    }

    private void send(PaymentCommand command) {
        kafka.send(Topics.PAYMENT_COMMANDS, orderId, command);
    }

    private List<PaymentReply> awaitReplies(int count) {
        return kafka.awaitMessages(Topics.PAYMENT_REPLIES, orderId, PaymentReply.class, count);
    }

    private String providerStatus() {
        return provider.findStatus(orderId.toString()).orElseThrow();
    }
}
