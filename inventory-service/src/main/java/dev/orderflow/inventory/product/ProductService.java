package dev.orderflow.inventory.product;

import java.math.BigDecimal;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class ProductService {

    private final ProductRepository products;
    private final StockRepository stock;

    public ProductService(ProductRepository products, StockRepository stock) {
        this.products = products;
        this.stock = stock;
    }

    @Transactional
    public Product create(String id, String name, BigDecimal price, int initialStock) {
        if (products.existsById(id)) {
            throw new ProductAlreadyExistsException(id);
        }
        Product product = products.save(new Product(id, name, price));
        stock.save(new Stock(id, initialStock));
        return product;
    }

    @Transactional(readOnly = true)
    public Product get(String id) {
        return products.findById(id).orElseThrow(() -> new ProductNotFoundException(id));
    }

    @Transactional(readOnly = true)
    public int availableStock(String id) {
        return stock.findById(id).orElseThrow(() -> new ProductNotFoundException(id)).getAvailable();
    }
}
