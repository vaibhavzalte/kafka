package com.uv.order_service.entity;

import lombok.Data;

@Data
public class OrderEntity {
    private Long orderId;
    private String customerName;
    private String productName;
    private Integer quantity;
    private Double price;
}
