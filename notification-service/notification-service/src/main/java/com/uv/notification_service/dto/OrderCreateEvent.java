package com.uv.notification_service.dto;

public record OrderCreateEvent(
        Long orderId,
        Long customerId,
        Long productId,
        int quantity
) {
}
