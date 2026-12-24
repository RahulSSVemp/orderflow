package dev.orderflow.payment.provider;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties("payment.mock")
public record MockProviderSettings(@NotNull Mode mode, @Min(0) @Max(60_000) long delayMs) {

    public enum Mode {
        APPROVE,
        DECLINE,
        /** The provider is down. Nothing is charged. */
        ERROR,
        /** The provider charges, but its answer never reaches us. */
        LOST_RESPONSE
    }
}
