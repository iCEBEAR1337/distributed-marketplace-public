package com.common;

/**
 * Record-Klasse für Antworten von Sellers an den Marketplace.
 * Repräsentiert das Ergebnis einer Produktanfrage.
 * Records sind automatisch unveränderlich und thread-sicher,
 * perfekt für die verteilte Umgebung.
 */
public record ProductResponse(String orderId, String productId, boolean success, String message) {

    @Override
    public String toString() {
        return "ProductResponse{" +
                "orderId='" + orderId + '\'' +
                ", productId='" + productId + '\'' +
                ", success=" + success +
                ", message='" + message + '\'' +
                '}';
    }
}
