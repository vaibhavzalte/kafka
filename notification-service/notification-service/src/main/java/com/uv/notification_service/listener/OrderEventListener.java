package com.uv.notification_service.listener;

import com.uv.notification_service.dto.OrderCreateEvent;
import org.springframework.stereotype.Component;

@Component
public class OrderEventListener {

    // ================= DIRECT EXCHANGE =================
    public void directOrderListener(OrderCreateEvent event) {

        System.out.println(
                "NOTIFICATION | DIRECT EXCHANGE | " + event
        );
    }

    // ================= TOPIC EXCHANGE =================
    public void topicOrderListener(OrderCreateEvent event) {

        System.out.println(
                "NOTIFICATION | TOPIC EXCHANGE | " + event
        );
    }

    // ================= FANOUT EXCHANGE =================
    public void fanoutOrderListener(OrderCreateEvent event) {

        System.out.println(
                "NOTIFICATION | FANOUT EXCHANGE | " + event
        );
    }

    // ================= HEADERS EXCHANGE =================
    public void headersOrderListener(OrderCreateEvent event) {

        System.out.println(
                "NOTIFICATION | HEADERS EXCHANGE | " + event
        );
    }
}
