package com.common;

import java.util.*;
import java.util.regex.Pattern;

/**
 * Serialisierung für Nachrichten mit Produktmengen
 */
public class MessageSerializer {
    private static final String FIELD_SEPARATOR = "|||";
    private static final String LIST_SEPARATOR = ";;;";
    private static final String QUANTITY_SEPARATOR = ":";

    /**
     * Serialisiert eine ProductRequest mit Menge
     * Format: orderId|||productId|||action|||quantity
     */
    public static String serialize(ProductRequest request) {
        return String.join(FIELD_SEPARATOR,
                request.orderId,
                request.productId,
                request.action,
                String.valueOf(request.quantity)
        );
    }

    /**
     * Serialisiert eine ProductResponse
     */
    public static String serialize(ProductResponse response) {
        return String.join(FIELD_SEPARATOR,
                response.orderId(),
                response.productId(),
                String.valueOf(response.success()),
                response.message()
        );
    }

    /**
     * Serialisiert eine Order mit Produktmengen
     * Format: orderId|||product1:quantity1;;;product2:quantity2;;;product3:quantity3
     * Beispiel: order-5|||apple:2;;;banana:1;;;socks:3
     */
    public static String serializeOrder(Order order) {
        List<String> productEntries = new ArrayList<>();
        for (Map.Entry<String, Integer> entry : order.productQuantities().entrySet()) {
            productEntries.add(entry.getKey() + QUANTITY_SEPARATOR + entry.getValue());
        }

        return String.join(FIELD_SEPARATOR,
                order.orderId(),
                String.join(LIST_SEPARATOR, productEntries)
        );
    }

    /**
     * Serialisiert ein OrderResult (unverändert - verwendet String-Listen)
     */
    public static String serializeOrderResult(OrderResult result) {
        String successfulProducts = result.successfulProducts().isEmpty() ? "" :
                String.join(LIST_SEPARATOR, result.successfulProducts());
        String failedProducts = result.failedProducts().isEmpty() ? "" :
                String.join(LIST_SEPARATOR, result.failedProducts());

        return String.join(FIELD_SEPARATOR,
                result.orderId(),
                String.valueOf(result.success()),
                result.message(),
                successfulProducts,
                failedProducts
        );
    }

    /**
     * Deserialisiert eine Order mit Produktmengen
     * Format: orderId|||product1:quantity1;;;product2:quantity2
     */
    public static Order deserializeOrder(String data) {
        try {
            String[] parts = data.split(Pattern.quote(FIELD_SEPARATOR));
            if (parts.length != 2) {
                throw new IllegalArgumentException("Ungültiges Order-Format: Falsche Anzahl an Feldern");
            }

            String orderId = parts[0];
            Map<String, Integer> productQuantities = new HashMap<>();

            if (!parts[1].isEmpty()) {
                String[] productEntries = parts[1].split(Pattern.quote(LIST_SEPARATOR));
                for (String entry : productEntries) {
                    String[] productQuantity = entry.split(Pattern.quote(QUANTITY_SEPARATOR));
                    if (productQuantity.length == 2) {
                        String productId = productQuantity[0];
                        int quantity = Integer.parseInt(productQuantity[1]);
                        productQuantities.put(productId, quantity);
                    }
                }
            }

            return new Order(orderId, productQuantities);
        } catch (Exception e) {
            throw new IllegalArgumentException("Fehler beim Deserialisieren der Order: " + e.getMessage());
        }
    }

    /**
     * Deserialisiert ProductRequest mit Menge
     * Format: orderId|||productId|||action|||quantity
     */
    public static ProductRequest deserializeRequest(String data) {
        String[] parts = data.split(Pattern.quote(FIELD_SEPARATOR));
        if (parts.length == 3) {
            // Backward-Compatibility: Alte Requests ohne Menge
            return new ProductRequest(parts[0], parts[1], parts[2], 1);
        } else if (parts.length == 4) {
            // Neue Requests mit Menge
            return new ProductRequest(parts[0], parts[1], parts[2], Integer.parseInt(parts[3]));
        } else {
            throw new IllegalArgumentException("Ungültiges Request-Format");
        }
    }

    /**
     * Deserialisiert OrderResult (unverändert)
     */
    public static OrderResult deserializeOrderResult(String data) {
        try {
            String[] parts = data.split(Pattern.quote(FIELD_SEPARATOR), 5);
            if (parts.length != 5) {
                throw new IllegalArgumentException("Ungültiges OrderResult-Format: " + parts.length + " Felder statt 5");
            }

            String orderId = parts[0];
            boolean success = Boolean.parseBoolean(parts[1]);
            String message = parts[2];

            List<String> successfulProducts = new ArrayList<>();
            if (!parts[3].isEmpty()) {
                successfulProducts = Arrays.asList(parts[3].split(Pattern.quote(LIST_SEPARATOR)));
            }

            List<String> failedProducts = new ArrayList<>();
            if (!parts[4].isEmpty()) {
                failedProducts = Arrays.asList(parts[4].split(Pattern.quote(LIST_SEPARATOR)));
            }

            return new OrderResult(orderId, success, message, successfulProducts, failedProducts);
        } catch (Exception e) {
            throw new IllegalArgumentException("Fehler beim Deserialisieren des OrderResult: " + e.getMessage());
        }
    }

    /**
     * Deserialisiert ProductResponse (unverändert)
     */
    public static ProductResponse deserializeResponse(String data) {
        String[] parts = data.split(Pattern.quote(FIELD_SEPARATOR));
        if (parts.length != 4) {
            throw new IllegalArgumentException("Ungültiges Response-Format");
        }
        return new ProductResponse(
                parts[0],
                parts[1],
                Boolean.parseBoolean(parts[2]),
                parts[3]
        );
    }
}