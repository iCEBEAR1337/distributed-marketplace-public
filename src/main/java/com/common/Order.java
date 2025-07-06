package com.common;

import java.util.List;

public record Order(String orderId, List<String> productIds) {
    // Constructor

    // toString für besseres Debugging
    @Override
    public String toString() {
        return "Order{" +
                "orderId='" + orderId + '\'' +
                ", productIds=" + productIds +
                '}';
    }
}
