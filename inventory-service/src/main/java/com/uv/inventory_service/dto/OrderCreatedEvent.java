package com.uv.inventory_service.dto;

public record OrderCreatedEvent(
        Long orderId,
        Long customerId,
        Long productId,
        int quantity
) {
}
