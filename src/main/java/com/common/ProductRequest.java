package com.common;

public class ProductRequest {
    public String orderId;
    public String productId;
    public String action;
    public int quantity; // Neue Menge

    /**
     * Datenklasse für Anfragen zwischen Marketplace und Seller mit Mengenangabe
     * Repräsentiert eine einzelne Produktanfrage innerhalb einer Order
     * Wird verwendet für:
     * - Reservierungsanfragen (action = "order", quantity = gewünschte Menge)
     * - Stornierungsanfragen (action = "cancel", quantity = zu stornierende Menge)
     */
    public ProductRequest(String orderId, String productId, String action, int quantity) {
        this.orderId = orderId;
        this.productId = productId;
        this.action = action;
        this.quantity = quantity;
    }

    /**
     * Backward-Compatibility Konstruktor (Menge = 1)
     */
    public ProductRequest(String orderId, String productId, String action) {
        this(orderId, productId, action, 1);
    }

    @Override
    public String toString() {
        return "ProductRequest{" +
                "orderId='" + orderId + '\'' +
                ", productId='" + productId + '\'' +
                ", action='" + action + '\'' +
                ", quantity=" + quantity +
                '}';
    }
}