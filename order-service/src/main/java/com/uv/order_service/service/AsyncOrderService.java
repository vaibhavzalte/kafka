package com.uv.order_service.service;

import com.uv.order_service.dto.OrderCreateEvent;
import lombok.AllArgsConstructor;
import org.springframework.stereotype.Service;

@Service
@AllArgsConstructor
public class AsyncOrderService {

    public String directInventory(OrderCreateEvent event) {

        return "Message sent to Inventory using Direct Exchange";
    }

    public String directNotifications(OrderCreateEvent event) {

        return "Message sent to Notifications using Direct Exchange";
    }

    public String topicCreated(OrderCreateEvent event) {

        return "Order created event sent using topic exchange";
    }

    public String topicPaymentFailed(OrderCreateEvent event) {

        return "Order payment failed event sent using Topic Exchange";
    }

    public String fanout(OrderCreateEvent event) {

        return "Message sent to all queues using Fanout Exchange";
    }

    public String headers(String department, OrderCreateEvent event) {

        return "Message sent to Headers Exchange with department header";
    }
}
