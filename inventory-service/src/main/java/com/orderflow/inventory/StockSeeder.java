package com.orderflow.inventory;

import com.orderflow.inventory.domain.StockItem;
import com.orderflow.inventory.domain.StockItemRepository;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

@Component
public class StockSeeder implements CommandLineRunner {

    private final StockItemRepository repo;

    public StockSeeder(StockItemRepository repo) {
        this.repo = repo;
    }

    @Override
    public void run(String... args) {
        if (repo.count() == 0) {
            repo.save(new StockItem("p1", 100));
            repo.save(new StockItem("p2", 5));
        }
    }
}