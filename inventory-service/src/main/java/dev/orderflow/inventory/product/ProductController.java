package dev.orderflow.inventory.product;

import jakarta.validation.Valid;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.math.BigDecimal;
import java.util.List;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/products")
public class ProductController {

    public record CreateProductRequest(
            @NotBlank @Size(max = 64) String id,
            @NotBlank @Size(max = 200) String name,
            @NotNull @DecimalMin("0.00") @Digits(integer = 6, fraction = 2) BigDecimal price,
            @Min(0) int initialStock) {
    }

    public record UpdateProductRequest(
            @NotBlank @Size(max = 200) String name,
            @NotNull @DecimalMin("0.00") @Digits(integer = 6, fraction = 2) BigDecimal price) {
    }

    public record StockResponse(String productId, int available) {
    }

    private final ProductService products;

    public ProductController(ProductService products) {
        this.products = products;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public ProductDetails create(@Valid @RequestBody CreateProductRequest request) {
        return products.create(request.id(), request.name(), request.price(), request.initialStock());
    }

    @GetMapping
    public List<ProductWithStock> list() {
        return products.findAll();
    }

    @GetMapping("/{id}")
    public ProductDetails get(@PathVariable String id) {
        return products.get(id);
    }

    @PutMapping("/{id}")
    public ProductDetails update(@PathVariable String id, @Valid @RequestBody UpdateProductRequest request) {
        return products.update(id, request.name(), request.price());
    }

    @GetMapping("/{id}/stock")
    public StockResponse stock(@PathVariable String id) {
        return new StockResponse(id, products.availableStock(id));
    }
}
