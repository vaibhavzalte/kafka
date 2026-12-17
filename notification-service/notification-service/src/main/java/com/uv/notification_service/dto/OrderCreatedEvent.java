package com.uv.notification_service.dto;

public record OrderCreatedEvent(
        Long orderId,
        Long customerId,
        Long productId,
        int quantity
) {
}
