package com.common;

import java.util.Map;
import java.util.stream.Collectors;

/**
 * Record-Klasse für eine Bestellung im Marketplace-System mit Produktmengen
 * Enthält jetzt eine Map mit Produkt -> Menge statt nur Produktnamen
 */
public record Order(String orderId, Map<String, Integer> productQuantities) {

    /**
     * Hilfsmethode für Backward-Compatibility - gibt alle Produktnamen zurück
     * @return Liste aller bestellten Produkte (ohne Mengen)
     */
    public java.util.List<String> productIds() {
        return new java.util.ArrayList<>(productQuantities.keySet());
    }

    /**
     * Gibt die Gesamtanzahl aller bestellten Items zurück
     * @return Summe aller Mengen
     */
    public int getTotalItems() {
        return productQuantities.values().stream().mapToInt(Integer::intValue).sum();
    }

    /**
     * Formatiert die Bestellung für Logs: "apple(2), banana(1), socks(3)"
     * @return Formatierte String-Darstellung
     */
    public String getFormattedProducts() {
        return productQuantities.entrySet().stream()
                .map(entry -> entry.getKey() + "(" + entry.getValue() + ")")
                .collect(Collectors.joining(", "));
    }

    @Override
    public String toString() {
        return "Order{" +
                "orderId='" + orderId + '\'' +
                ", productQuantities=" + productQuantities +
                ", totalItems=" + getTotalItems() +
                '}';
    }
}