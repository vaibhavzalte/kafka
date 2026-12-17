package com.uv.order_service.service;

import com.uv.order_service.dto.OrderCreateEvent;
import lombok.AllArgsConstructor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
@AllArgsConstructor
public class AsyncOrderService {
    KafkaTemplate<String, OrderCreateEvent> kafkaTemplate;
    public String eventToInventory(OrderCreateEvent event) {
        kafkaTemplate.send("inventory-topic", event);
        return "Event sent to Inventory";
    }
}
