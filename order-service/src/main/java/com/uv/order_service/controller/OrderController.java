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

    // ================= DIRECT EXCHANGE =================
    @PostMapping("/direct/inventory")
    public String directInventory(@RequestBody OrderCreateEvent event) {
        return asyncOrderService.directInventory(event);
    }

    @PostMapping("/direct/notification")
    public String directNotifications(@RequestBody OrderCreateEvent event) {
        return asyncOrderService.directNotifications(event);
    }

    // ================= TOPIC EXCHANGE =================
    @PostMapping("/topic/created")
    public String topicCreated(@RequestBody OrderCreateEvent event) {
        return asyncOrderService.topicCreated(event);
    }

    @PostMapping("/topic/payment-failed")
    public String topicPaymentFailed(@RequestBody OrderCreateEvent event) {
        return asyncOrderService.topicPaymentFailed(event);
    }

    // ================= FANOUT EXCHANGE =================
    @PostMapping("/fanout")
    public String fanout(@RequestBody OrderCreateEvent event) {
        return asyncOrderService.fanout(event);
    }

    // ================= HEADERS EXCHANGE =================
    @PostMapping("/headers/{department}")
    public String headers(
            @PathVariable String department,
            @RequestBody OrderCreateEvent event
    ) {
        return asyncOrderService.headers(department, event);
    }
}
