package com.uv.order_service.dto;

public record OrderCreatedEvent(
        Long orderId,
        Long customerId,
        Long productId,
        Integer quantity,
        Double price
) {
}
