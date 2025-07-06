package com.common;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;
import java.util.Random;

public class ConfigurationManager {
    private static final Properties properties = new Properties();
    private static final Random random = new Random();

    static {
        try (InputStream input = ConfigurationManager.class.getClassLoader()
                .getResourceAsStream("config.properties")) {
            if (input == null) {
                throw new RuntimeException("Konfigurationsdatei 'config.properties' nicht im Classpath gefunden");
            }
            properties.load(input);
        } catch (IOException e) {
            throw new RuntimeException("Konnte Konfigurationsdatei nicht laden", e);
        }
    }

    // Hilfsmethode für normalverteilte Zufallszahlen
    public static long getNormalDistributionValue(double mean, double stddev) {
        return Math.max(0, Math.round(random.nextGaussian() * stddev + mean));
    }

    // Order Generator Konfiguration
    public static long getNextOrderDelay() {
        return getNormalDistributionValue(
                getLongProperty("order.arrival.mean.delay.ms"),
                getLongProperty("order.arrival.stddev.ms")
        );
    }

    // Seller Processing Konfiguration
    public static long getProcessingTime() {
        return getNormalDistributionValue(
                getLongProperty("seller.processing.mean.time.ms"),
                getLongProperty("seller.processing.stddev.ms")
        );
    }

    // Seller Wahrscheinlichkeiten
    public static boolean willReceiveMessage() {
        return random.nextDouble() * 100 < getDoubleProperty("seller.probability.receive.message");
    }

    public static boolean willProcessWithoutConfirm() {
        return random.nextDouble() * 100 < getDoubleProperty("seller.probability.process.without.confirm");
    }

    public static boolean willSimulateCrash() {
        return random.nextDouble() * 100 < getDoubleProperty("seller.probability.simulated.crash");
    }

    public static boolean hasNoStock() {
        return random.nextDouble() * 100 < getDoubleProperty("seller.probability.no.stock");
    }

    // Stock Konfiguration
    public static long getRefreshInterval() {
        return getNormalDistributionValue(
                getLongProperty("seller.refresh.interval.mean.ms"),
                getLongProperty("seller.refresh.interval.stddev.ms")
        );
    }

    // Generische Hilfsmethoden - öffentlich für flexible Nutzung
    public static long getLongProperty(String key) {
        return Long.parseLong(properties.getProperty(key));
    }

    public static double getDoubleProperty(String key) {
        return Double.parseDouble(properties.getProperty(key));
    }
}