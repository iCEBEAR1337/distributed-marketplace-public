package com.common;

import java.util.Arrays;
import java.util.List;
import java.util.regex.Pattern;

public class MessageSerializer {
    private static final String FIELD_SEPARATOR = "|||";
    private static final String LIST_SEPARATOR = ";;;";

    public static String serialize(ProductRequest request) {
        return String.join(FIELD_SEPARATOR,
                request.orderId,
                request.productId,
                request.action
        );
    }

    public static String serialize(ProductResponse response) {
        return String.join(FIELD_SEPARATOR,
                response.orderId,
                response.productId,
                String.valueOf(response.success),
                response.message
        );
    }

    public static String serializeOrder(Order order) {
        return String.join(FIELD_SEPARATOR,
                order.getOrderId(),
                String.join(LIST_SEPARATOR, order.getProductIds())
        );
    }

    public static Order deserializeOrder(String data) {
        try {
            String[] parts = data.split(Pattern.quote(FIELD_SEPARATOR));
            if (parts.length != 2) {
                throw new IllegalArgumentException("Ungültiges Order-Format: Falsche Anzahl an Feldern");
            }

            String orderId = parts[0];
            List<String> productIds = Arrays.asList(parts[1].split(Pattern.quote(LIST_SEPARATOR)));

            return new Order(orderId, productIds);
        } catch (Exception e) {
            throw new IllegalArgumentException("Fehler beim Deserialisieren der Order: " + e.getMessage());
        }
    }

    public static ProductRequest deserializeRequest(String data) {
        String[] parts = data.split(Pattern.quote(FIELD_SEPARATOR));
        if (parts.length != 3) {
            throw new IllegalArgumentException("Ungültiges Request-Format");
        }
        return new ProductRequest(parts[0], parts[1], parts[2]);
    }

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