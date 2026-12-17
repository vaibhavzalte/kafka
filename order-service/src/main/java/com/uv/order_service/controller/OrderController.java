package com.uv.order_service.controller;

import com.uv.order_service.dto.OrderCreatedEvent;
import com.uv.order_service.service.AsyncOrderService;
import lombok.AllArgsConstructor;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@AllArgsConstructor
@RequestMapping("/orders")
public class OrderController {

    private final AsyncOrderService asyncOrderService;

    @PostMapping("/event-to/inventory")
    public String eventToInventory(@RequestBody OrderCreatedEvent event) {
        asyncOrderService.publishOrderCreatedEvent(event);
        return "Order Event Send To Inventory";
    }
}
