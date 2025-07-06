package com.common;

import java.util.Arrays;
import java.util.List;
import java.util.regex.Pattern;

/**
 * Diese Klasse macht aus Java-Objekten Text und umgekehrt.
 * Wir brauchen das, weil wir über das Netzwerk nur Text schicken können.
 */
public class MessageSerializer {
    private static final String FIELD_SEPARATOR = "|||";
    private static final String LIST_SEPARATOR = ";;;";

    /**
     * Serialisiert eine ProductRequest in einen String für die Übertragung.
     * Format: orderId|||productId|||action
     *
     * @param request Die zu serialisierende Anfrage
     * @return Serialisierter String
     */
    public static String serialize(ProductRequest request) {
        return String.join(FIELD_SEPARATOR,
                request.orderId,
                request.productId,
                request.action
        );
    }

    /**
     * Serialisiert eine ProductResponse in einen String für die Übertragung.
     * Format: orderId|||productId|||success|||message
     *
     * @param response Die zu serialisierende Antwort
     * @return Serialisierter String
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
     * Serialisiert eine Order in einen String für die Übertragung.
     * Format: orderId|||productId1;;;productId2;;;productId3
     *
     * @param order Die zu serialisierende Bestellung
     * @return Serialisierter String
     */
    public static String serializeOrder(Order order) {
        return String.join(FIELD_SEPARATOR,
                order.orderId(),
                String.join(LIST_SEPARATOR, order.productIds())
        );
    }

    /**
     * Deserialisiert einen String zurück in ein Order-Objekt.
     * Erwartet Format: orderId|||productId1;;;productId2;;;productId3
     *
     * @param data Der empfangene String
     * @return Deserialisierte Order
     * @throws IllegalArgumentException bei ungültigem Format
     */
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

    /**
     * Deserialisiert einen String zurück in ein ProductRequest-Objekt.
     * Erwartet Format: orderId|||productId|||action
     *
     * @param data Der empfangene String
     * @return Deserialisierte ProductRequest
     * @throws IllegalArgumentException bei ungültigem Format
     */
    public static ProductRequest deserializeRequest(String data) {
        String[] parts = data.split(Pattern.quote(FIELD_SEPARATOR));
        if (parts.length != 3) {
            throw new IllegalArgumentException("Ungültiges Request-Format");
        }
        return new ProductRequest(parts[0], parts[1], parts[2]);
    }

    /**
     * Deserialisiert einen String zurück in ein ProductResponse-Objekt.
     * Erwartet Format: orderId|||productId|||success|||message
     *
     * @param data Der empfangene String
     * @return Deserialisierte ProductResponse
     * @throws IllegalArgumentException bei ungültigem Format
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