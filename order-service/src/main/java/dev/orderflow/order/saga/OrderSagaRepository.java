package dev.orderflow.order.saga;

import jakarta.persistence.LockModeType;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;

public interface OrderSagaRepository extends JpaRepository<OrderSaga, UUID> {

    /**
     * SELECT ... FOR UPDATE. Two events for one order can arrive at the same moment on different
     * threads. The second waits here, and then sees the state the first one left behind.
     */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select s from OrderSaga s where s.orderId = :orderId")
    Optional<OrderSaga> findAndLock(UUID orderId);
}
