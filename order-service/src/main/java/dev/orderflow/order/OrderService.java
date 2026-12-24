package dev.orderflow.order;

import dev.orderflow.order.api.CreateOrderRequest;
import dev.orderflow.order.api.OrderResponse;
import dev.orderflow.order.saga.OrderSagaOrchestrator;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OrderService {

    private final OrderRepository orders;
    private final OrderSagaOrchestrator saga;

    public OrderService(OrderRepository orders, OrderSagaOrchestrator saga) {
        this.orders = orders;
        this.saga = saga;
    }

    /** Saves the order and its saga state in one transaction, so neither exists without the other. */
    @Transactional
    public OrderResponse create(CreateOrderRequest request) {
        Order order = new Order(request.customerId());
        request.items().forEach(item -> order.addItem(item.productId(), item.quantity()));
        orders.save(order);
        saga.start(order);
        return OrderResponse.from(order);
    }

    @Transactional(readOnly = true)
    public OrderResponse get(UUID orderId) {
        return orders.findById(orderId)
                .map(OrderResponse::from)
                .orElseThrow(() -> new OrderNotFoundException(orderId));
    }
}
