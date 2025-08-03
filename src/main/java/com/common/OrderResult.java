package com.common;

import java.util.List;

/**
 * Record-Klasse für das finale Ergebnis einer Bestellung
 * Wird vom Marketplace an den OrderGenerator gesendet, um über
 * Erfolg oder Misserfolg der gesamten Transaktion zu informieren
 */
public record OrderResult(
        String orderId,
        boolean success,
        String message,
        List<String> successfulProducts,  // Produkte, die erfolgreich reserviert wurden
        List<String> failedProducts       // Produkte, die nicht verfügbar waren
) {

    @Override
    public String toString() {
        return "OrderResult{" +
                "orderId='" + orderId + '\'' +
                ", success=" + success +
                ", message='" + message + '\'' +
                ", successfulProducts=" + successfulProducts +
                ", failedProducts=" + failedProducts +
                '}';
    }
}