package com.uv.order_service.controller;

import com.uv.order_service.dto.OrderCreateEvent;
import com.uv.order_service.service.AsyncOrderService;
import lombok.AllArgsConstructor;
import org.springframework.web.bind.annotation.*;

@RestController
@AllArgsConstructor
@RequestMapping("/orders")
public class OrderController {

    private final AsyncOrderService asyncOrderService;

    @PostMapping("/event-to/inventory")
    public String eventToInventory(@RequestBody OrderCreateEvent event) {
        return asyncOrderService.eventToInventory(event);
    }
}
