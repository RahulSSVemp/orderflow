package dev.orderflow.inventory.product;

import java.util.List;
import org.springframework.data.domain.Limit;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

public interface ProductRepository extends JpaRepository<Product, String> {

    @Query("""
            select new dev.orderflow.inventory.product.ProductWithStock(p.id, p.name, p.price, s.available)
            from Product p join Stock s on s.productId = p.id order by p.name, p.id""")
    List<ProductWithStock> findAllWithStock(Limit limit);
}
