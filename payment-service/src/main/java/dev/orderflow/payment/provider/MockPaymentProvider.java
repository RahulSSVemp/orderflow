package dev.orderflow.payment.provider;

import dev.orderflow.payment.provider.MockProviderSettings.Mode;
import java.math.BigDecimal;
import java.util.Optional;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/**
 * Stands in for a real provider. It keeps its own table and commits on its own,
 * just as an outside system would not take part in our transactions.
 */
@Component
@EnableConfigurationProperties(MockProviderSettings.class)
public class MockPaymentProvider implements PaymentProvider {

    private final JdbcClient jdbc;
    private volatile MockProviderSettings settings;

    public MockPaymentProvider(JdbcClient jdbc, MockProviderSettings settings) {
        this.jdbc = jdbc;
        this.settings = settings;
    }

    @Override
    public ChargeResult charge(String key, BigDecimal amount) {
        MockProviderSettings current = settings;
        waitFor(current.delayMs());
        failIfDown(current);

        String newStatus = current.mode() == Mode.DECLINE ? "DECLINED" : "CHARGED";
        int inserted = jdbc.sql("""
                        INSERT INTO mock_provider_charge (idempotency_key, amount, status)
                        VALUES (?, ?, ?) ON CONFLICT (idempotency_key) DO NOTHING""")
                .params(key, amount, newStatus).update();

        if (inserted == 1 && current.mode() == Mode.LOST_RESPONSE) {
            throw new PaymentProviderException("Connection lost while waiting for the provider");
        }
        // For a repeated key this is the status of the first call.
        return switch (findStatus(key).orElseThrow()) {
            case "CHARGED" -> ChargeResult.approve();
            case "DECLINED" -> ChargeResult.decline("Payment declined");
            default -> ChargeResult.decline("Payment was cancelled");
        };
    }

    @Override
    public void cancel(String key) {
        MockProviderSettings current = settings;
        waitFor(current.delayMs());
        failIfDown(current);
        jdbc.sql("""
                        INSERT INTO mock_provider_charge AS charge (idempotency_key, status)
                        VALUES (?, 'CANCELLED')
                        ON CONFLICT (idempotency_key) DO UPDATE SET status = 'REFUNDED'
                        WHERE charge.status = 'CHARGED'""")
                .param(key).update();
    }

    public Optional<String> findStatus(String key) {
        return jdbc.sql("SELECT status FROM mock_provider_charge WHERE idempotency_key = ?")
                .param(key).query(String.class).optional();
    }

    public MockProviderSettings getSettings() {
        return settings;
    }

    public void setSettings(MockProviderSettings settings) {
        this.settings = settings;
    }

    private static void failIfDown(MockProviderSettings current) {
        if (current.mode() == Mode.ERROR) {
            throw new PaymentProviderException("Provider is unavailable");
        }
    }

    private static void waitFor(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new PaymentProviderException("Interrupted while waiting for the provider");
        }
    }
}
