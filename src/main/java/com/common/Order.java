package com.common;

import java.util.List;

public class Order {
    // Diese Felder müssen public sein oder Getter/Setter haben, damit Gson sie serialisieren kann
    private final String orderId;
    private final List<String> productIds;

    // Constructor
    public Order(String orderId, List<String> productIds) {
        this.orderId = orderId;
        this.productIds = productIds;
    }

    // Getter für Gson
    public String getOrderId() {
        return orderId;
    }

    public List<String> getProductIds() {
        return productIds;
    }

    // Optional: toString für besseres Debugging
    @Override
    public String toString() {
        return "Order{" +
                "orderId='" + orderId + '\'' +
                ", productIds=" + productIds +
                '}';
    }
}
