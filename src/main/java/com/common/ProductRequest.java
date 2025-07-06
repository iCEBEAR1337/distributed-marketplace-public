package com.common;

public class ProductRequest {
    public String orderId;
    public String productId;
    public String action;

    /**
     * Datenklasse für Anfragen zwischen Marketplace und Seller.
     * Repräsentiert eine einzelne Produktanfrage innerhalb einer Order.
     * Wird verwendet für:
     * - Reservierungsanfragen (action = "order")
     * - Stornierungsanfragen (action = "cancel")
     */
    public ProductRequest(String orderId, String productId, String action) {
        this.orderId = orderId;
        this.productId = productId;
        this.action = action;
    }

    @Override
    public String toString() {
        return "ProductRequest{" +
                "orderId='" + orderId + '\'' +
                ", productId='" + productId + '\'' +
                ", action='" + action + '\'' +
                '}';
    }
}
