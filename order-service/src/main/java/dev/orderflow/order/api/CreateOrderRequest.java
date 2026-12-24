package dev.orderflow.order.api;

import com.fasterxml.jackson.annotation.JsonIgnore;
import jakarta.validation.Valid;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.util.List;
import java.util.Objects;

public record CreateOrderRequest(
        @NotBlank @Size(max = 64) String customerId,
        @NotEmpty @Size(max = 50) List<@NotNull @Valid Item> items) {

    public record Item(
            @NotBlank @Size(max = 64) String productId,
            @Min(1) @Max(1000) int quantity) {
    }

    @JsonIgnore
    @AssertTrue(message = "each product may appear only once")
    public boolean isProductsUnique() {
        if (items == null || items.stream().anyMatch(Objects::isNull)) {
            return true; // reported by the other constraints
        }
        return items.stream().map(Item::productId).distinct().count() == items.size();
    }
}
