package com.uv.inventory_service.listener;

import com.uv.inventory_service.dto.OrderCreateEvent;
import org.springframework.stereotype.Component;

@Component
public class OrderEventListener {

    // ================= DIRECT EXCHANGE =================

    public void directOrderListener(OrderCreateEvent event) {

        System.out.println(
                "INVENTORY | DIRECT EXCHANGE | " + event
        );
    }

    // ================= TOPIC EXCHANGE =================

    public void topicOrderListener(OrderCreateEvent event) {

        System.out.println(
                "INVENTORY | TOPIC EXCHANGE | " + event
        );
    }

    // ================= FANOUT EXCHANGE =================

    public void fanoutOrderListener(OrderCreateEvent event) {

        System.out.println(
                "INVENTORY | FANOUT EXCHANGE | " + event
        );
    }

    // ================= HEADERS EXCHANGE =================

    public void headersOrderListener(OrderCreateEvent event) {

        System.out.println(
                "INVENTORY | HEADERS EXCHANGE | " + event
        );
    }
}
