package com.uv.order_service.controller;

import com.uv.order_service.dto.OrderCreatedEvent;
import com.uv.order_service.service.AsyncOrderService;
import lombok.AllArgsConstructor;
import org.springframework.web.bind.annotation.*;

@RestController
@AllArgsConstructor
@RequestMapping("/orders")
public class OrderController {

    private final AsyncOrderService asyncOrderService;

    @PostMapping("/event-to/inventory")
    public String eventToInventory(@RequestBody OrderCreatedEvent event) {
        return asyncOrderService.eventToInventory(event);
    }
}
