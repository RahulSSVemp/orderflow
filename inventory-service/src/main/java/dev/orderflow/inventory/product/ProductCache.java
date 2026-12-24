package dev.orderflow.inventory.product;

import java.time.Duration;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/**
 * Product details in Redis. The cache is only a shortcut: if Redis fails, the error is logged and
 * the caller uses Postgres instead.
 */
@Component
public class ProductCache {

    private static final Logger log = LoggerFactory.getLogger(ProductCache.class);

    private final StringRedisTemplate redis;
    private final JsonMapper json;
    private final Duration timeToLive;

    public ProductCache(StringRedisTemplate redis, JsonMapper json,
                        @Value("${orderflow.product-cache.time-to-live}") Duration timeToLive) {
        this.redis = redis;
        this.json = json;
        this.timeToLive = timeToLive;
    }

    public Optional<ProductDetails> find(String productId) {
        try {
            return Optional.ofNullable(redis.opsForValue().get(key(productId)))
                    .map(value -> json.readValue(value, ProductDetails.class));
        } catch (RuntimeException e) {
            log.warn("Could not read product {} from the cache: {}", productId, e.toString());
            return Optional.empty();
        }
    }

    public void put(ProductDetails product) {
        try {
            redis.opsForValue().set(key(product.id()), json.writeValueAsString(product), timeToLive);
        } catch (RuntimeException e) {
            log.warn("Could not cache product {}: {}", product.id(), e.toString());
        }
    }

    /** If this fails, readers may see the old details until the entry expires. */
    public void evict(String productId) {
        try {
            redis.delete(key(productId));
        } catch (RuntimeException e) {
            log.warn("Could not remove product {} from the cache: {}", productId, e.toString());
        }
    }

    private static String key(String productId) {
        return "product:" + productId;
    }
}
