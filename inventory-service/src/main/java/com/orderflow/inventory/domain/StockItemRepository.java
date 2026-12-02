package com.orderflow.inventory.domain;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface StockItemRepository extends JpaRepository<StockItem, String> {

    @Modifying
    @Query("update StockItem s set s.available = s.available - :qty where s.productId = :productId and s.available >= :qty")
    int reserve(@Param("productId") String productId, @Param("qty") int qty);

    @Modifying
    @Query("update StockItem s set s.available = s.available + :qty where s.productId = :productId")
    int release(@Param("productId") String productId, @Param("qty") int qty);
}