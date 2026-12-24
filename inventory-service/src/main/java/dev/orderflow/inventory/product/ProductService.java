package dev.orderflow.inventory.product;

import java.math.BigDecimal;
import java.util.List;
import org.springframework.data.domain.Limit;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class ProductService {

    private final ProductRepository products;
    private final StockRepository stock;
    private final ProductCache cache;

    public ProductService(ProductRepository products, StockRepository stock, ProductCache cache) {
        this.products = products;
        this.stock = stock;
        this.cache = cache;
    }

    @Transactional
    public ProductDetails create(String id, String name, BigDecimal price, int initialStock) {
        if (products.existsById(id)) {
            throw new ProductAlreadyExistsException(id);
        }
        Product product = products.save(new Product(id, name, price));
        stock.save(new Stock(id, initialStock));
        return ProductDetails.from(product);
    }

    /** Cache-aside: try Redis, else read Postgres and remember the answer. */
    public ProductDetails get(String id) {
        return cache.find(id).orElseGet(() -> {
            ProductDetails product = ProductDetails.from(findProduct(id));
            cache.put(product);
            return product;
        });
    }

    /** Read from Postgres, not from the cache, because it includes the stock. */
    public List<ProductWithStock> findAll() {
        return products.findAllWithStock(Limit.of(100));
    }

    /**
     * Not @Transactional, so that save() commits by itself before the eviction. Evicting first would
     * let a reader put the old details back while the new ones are not visible yet.
     */
    public ProductDetails update(String id, String name, BigDecimal price) {
        Product product = findProduct(id);
        product.changeDetails(name, price);
        ProductDetails updated = ProductDetails.from(products.save(product));
        cache.evict(id);
        return updated;
    }

    /** Never cached: it changes with every order. */
    public int availableStock(String id) {
        return stock.findById(id).orElseThrow(() -> new ProductNotFoundException(id)).getAvailable();
    }

    private Product findProduct(String id) {
        return products.findById(id).orElseThrow(() -> new ProductNotFoundException(id));
    }
}
