package com.paymentlab.saga;

import com.paymentlab.gateway.Payment;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.util.Map;

/**
 * Module 10 entry point. checkout charges + writes the outbox event atomically;
 * the publisher and saga consumer then reserve inventory or compensate.
 */
@RestController
@RequestMapping("/api/saga")
public class SagaController {

    private final SagaService sagaService;
    private final InventoryDao inventoryDao;

    public SagaController(SagaService sagaService, InventoryDao inventoryDao) {
        this.sagaService = sagaService;
        this.inventoryDao = inventoryDao;
    }

    @PostMapping("/checkout")
    public Payment checkout(@RequestParam String sku,
                            @RequestParam(defaultValue = "1") int qty,
                            @RequestParam(defaultValue = "25.00") BigDecimal amount) {
        return sagaService.checkout(sku, qty, amount);
    }

    @GetMapping("/inventory/{sku}")
    public Map<String, Object> inventory(@PathVariable String sku) {
        return Map.of("sku", sku, "available", inventoryDao.available(sku));
    }
}
