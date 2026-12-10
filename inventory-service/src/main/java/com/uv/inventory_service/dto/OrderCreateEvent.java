package com.uv.inventory_service.dto;

public record OrderCreateEvent(
        Long orderId,
        Long customerId,
        Long productId,
        int quantity
) {
}
