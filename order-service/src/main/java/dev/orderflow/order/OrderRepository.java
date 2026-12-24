package dev.orderflow.order;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface OrderRepository extends JpaRepository<Order, UUID> {

    Optional<Order> findByCustomerIdAndIdempotencyKey(String customerId, String idempotencyKey);

    List<Order> findTop100ByOrderByCreatedAtDesc();

    List<Order> findTop100ByCustomerIdOrderByCreatedAtDesc(String customerId);
}
