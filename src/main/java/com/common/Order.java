package com.common;

import java.util.List;

/**
 * Record-Klasse für eine Bestellung im Marketplace-System.
 * Records sind unveränderliche Datenklassen, die automatisch equals(), hashCode(),
 * toString() und Getter-Methoden generieren.
 * <p>
 * Eine Order repräsentiert eine Kundenbestellung mit eindeutiger ID und
 * einer Liste von gewünschten Produkten.
 */
public record Order(String orderId, List<String> productIds) {
    // toString für besseres Debugging
    @Override
    public String toString() {
        return "Order{" +
                "orderId='" + orderId + '\'' +
                ", productIds=" + productIds +
                '}';
    }
}
