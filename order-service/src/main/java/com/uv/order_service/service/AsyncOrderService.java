package com.uv.order_service.service;

import com.uv.order_service.dto.OrderCreatedEvent;
import lombok.AllArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
@AllArgsConstructor
@Slf4j
public class AsyncOrderService {
    KafkaTemplate<String, OrderCreatedEvent> kafkaTemplate;
    public String eventToInventory(OrderCreatedEvent event) {
        kafkaTemplate.send("order-topic", event);
        return "Event sent to Inventory";
    }
    public void publishOrderCreatedEvent(OrderCreatedEvent event) {

        kafkaTemplate.send(
                "order-topic",
                event.orderId().toString(),
                event
        ).whenComplete((result, exception) -> {

            if (exception == null) {

                log.info(
                        "Event published successfully. Topic: {}, Partition: {}, Offset: {}",
                        result.getRecordMetadata().topic(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset()
                );

            } else {
                log.error("Failed to publish order event", exception);
            }
        });
    }
}
