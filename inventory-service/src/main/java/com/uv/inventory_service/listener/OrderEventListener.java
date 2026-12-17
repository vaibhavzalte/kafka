package com.uv.inventory_service.listener;

import com.uv.inventory_service.dto.OrderCreatedEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class OrderEventListener {

    @KafkaListener(topics = "order-topic",groupId = "inventory-group")
    public void ConsumerOrderCreatedEvent(OrderCreatedEvent event){
        System.out.println("Event consumed in inventory service"+event);
    }
}
