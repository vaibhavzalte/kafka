package com.uv.notification_service.listener;

import com.uv.notification_service.dto.OrderCreatedEvent;
import org.springframework.stereotype.Component;

@Component
public class OrderEventListener {

    // ================= DIRECT EXCHANGE =================
    public void directOrderListener(OrderCreatedEvent event) {

        System.out.println(
                "NOTIFICATION | DIRECT EXCHANGE | " + event
        );
    }

    // ================= TOPIC EXCHANGE =================
    public void topicOrderListener(OrderCreatedEvent event) {

        System.out.println(
                "NOTIFICATION | TOPIC EXCHANGE | " + event
        );
    }

    // ================= FANOUT EXCHANGE =================
    public void fanoutOrderListener(OrderCreatedEvent event) {

        System.out.println(
                "NOTIFICATION | FANOUT EXCHANGE | " + event
        );
    }

    // ================= HEADERS EXCHANGE =================
    public void headersOrderListener(OrderCreatedEvent event) {

        System.out.println(
                "NOTIFICATION | HEADERS EXCHANGE | " + event
        );
    }
}
