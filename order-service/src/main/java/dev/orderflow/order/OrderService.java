package dev.orderflow.order;

import dev.orderflow.order.api.CreateOrderRequest;
import dev.orderflow.order.api.OrderResponse;
import dev.orderflow.order.api.OrderSummary;
import dev.orderflow.order.saga.OrderSagaOrchestrator;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

@Service
public class OrderService {

    private final OrderRepository orders;
    private final OrderSagaOrchestrator saga;
    private final TransactionTemplate transaction;
    private final JsonMapper json;

    public OrderService(OrderRepository orders, OrderSagaOrchestrator saga,
                        TransactionTemplate transaction, JsonMapper json) {
        this.orders = orders;
        this.saga = saga;
        this.transaction = transaction;
        this.json = json;
    }

    /**
     * Creates the order, or returns the existing one if this customer already used the key.
     *
     * <p>Two identical requests can both find nothing and both try to insert. The unique constraint
     * lets only one through, and the other then reads the winner's order. That read needs a new
     * transaction, because Postgres refuses further queries in one that has failed. This is why the
     * transactions are explicit here instead of @Transactional.
     */
    public OrderResponse create(String idempotencyKey, CreateOrderRequest request) {
        String requestHash = hash(request);
        Optional<OrderResponse> existing = findExisting(idempotencyKey, request, requestHash);
        if (existing.isPresent()) {
            return existing.get();
        }
        try {
            return transaction.execute(status -> insert(idempotencyKey, request, requestHash));
        } catch (DataIntegrityViolationException e) {
            return findExisting(idempotencyKey, request, requestHash).orElseThrow(() -> e);
        }
    }

    public OrderResponse get(UUID orderId) {
        return transaction.execute(status -> orders.findById(orderId)
                .map(OrderResponse::from)
                .orElseThrow(() -> new OrderNotFoundException(orderId)));
    }

    /** The latest 100 orders, of one customer or of everyone if no customer is given. */
    public List<OrderSummary> findLatest(String customerId) {
        List<Order> latest = customerId == null
                ? orders.findTop100ByOrderByCreatedAtDesc()
                : orders.findTop100ByCustomerIdOrderByCreatedAtDesc(customerId);
        return latest.stream().map(OrderSummary::from).toList();
    }

    /** Saves the order, its saga state and the first command together, so none exists without the others. */
    private OrderResponse insert(String idempotencyKey, CreateOrderRequest request, String requestHash) {
        Order order = new Order(request.customerId(), idempotencyKey, requestHash);
        request.items().forEach(item -> order.addItem(item.productId(), item.quantity()));
        orders.saveAndFlush(order);
        saga.start(order);
        return OrderResponse.from(order);
    }

    private Optional<OrderResponse> findExisting(String key, CreateOrderRequest request, String requestHash) {
        return transaction.execute(status -> orders
                .findByCustomerIdAndIdempotencyKey(request.customerId(), key)
                .map(order -> {
                    if (!order.getRequestHash().equals(requestHash)) {
                        throw new IdempotencyKeyReusedException();
                    }
                    return OrderResponse.from(order);
                }));
    }

    /** Hashes the parsed request, so differences in whitespace or field order do not matter. */
    private String hash(CreateOrderRequest request) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(json.writeValueAsBytes(request));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e); // every Java runtime must provide SHA-256
        }
    }
}
