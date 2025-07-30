package com.common;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;
import java.util.Random;

import static com.test.TestScenarioRunner.LOGGER;

/**
 * Zentrale Konfigurationsverwaltung für das Distributed Marketplace System
 * Lädt Konfigurationswerte aus config.properties und stellt Methoden für normalverteilte Zufallswerte und Wahrscheinlichkeitsprüfungen bereit
 */
public class ConfigurationManager {
    private static final Properties properties = new Properties();
    private static final Random random = new Random();

    /**
     * Static Initializer Block - wird beim ersten Laden der Klasse ausgeführt
     * Lädt die Konfigurationsdatei aus dem Classpath
     * Wirft RuntimeException, falls die Datei nicht gefunden wird
     */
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

    /**
     * Erzeugt normalverteilte Zufallszahlen basierend auf Mittelwert und Standardabweichung
     * Verwendet die Gaußsche Normalverteilung für realistische Verzögerungen
     * @param mean   Mittelwert der Verteilung
     * @param stddev Standardabweichung der Verteilung
     * @return Zufallswert (mindestens 0)
     */
    public static long getNormalDistributionValue(double mean, double stddev) {
        return Math.max(0, Math.round(random.nextGaussian() * stddev + mean)); // Math.max stellt sicher, dass keine negativen Werte zurückgegeben werden
    }

    /**
     * Berechnet die Verzögerung bis zur nächsten Order-Generierung
     * Nutzt Normalverteilung für realistische Abstände zwischen Bestellungen
     * @return Verzögerung in Millisekunden
     */
    public static long getNextOrderDelay() {
        return getNormalDistributionValue(
                getLongProperty("order.arrival.mean.delay.ms"),
                getLongProperty("order.arrival.stddev.ms")
        );
    }

    /**
     * Berechnet die Verarbeitungszeit eines Sellers für eine Anfrage
     * Simuliert realistische Verarbeitungszeiten mit Varianz
     * @return Verarbeitungszeit in Millisekunden
     */
    public static long getProcessingTime() {
        return getNormalDistributionValue(
                getLongProperty("seller.processing.mean.time.ms"),
                getLongProperty("seller.processing.stddev.ms")
        );
    }

    /**
     * Prüft, ob eine Nachricht empfangen wird (Simulation von Nachrichtenverlust)
     * @return true, wenn die Nachricht empfangen wird, false bei simuliertem Verlust
     */
    public static boolean willReceiveMessage() {
        return random.nextDouble() * 100 < getDoubleProperty("seller.probability.receive.message");
    }

    /**
     * Prüft, ob eine verarbeitete Nachricht nicht bestätigt wird
     * Simuliert Fehler, wo die Verarbeitung erfolgt, aber die Antwort verloren geht
     * @return true wenn keine Bestätigung gesendet wird
     */
    public static boolean willProcessWithoutConfirm() {
        return random.nextDouble() * 100 < getDoubleProperty("seller.probability.process.without.confirm");
    }

    /**
     * Prüft, ob ein Seller-Crash simuliert werden soll
     * Nachricht wird empfangen, aber System "stürzt ab" vor Verarbeitung
     * @return true wenn Crash simuliert werden soll
     */
    public static boolean willSimulateCrash() {
        return random.nextDouble() * 100 < getDoubleProperty("seller.probability.simulated.crash");
    }

    /**
     * Prüft, ob "kein Bestand" simuliert werden soll
     * Simuliert technische Probleme beim Bestandszugriff (nicht echten Bestandsmangel)
     * @return true wenn Bestandssystem "nicht erreichbar" ist
     */
    public static boolean hasNoStock() {
        return random.nextDouble() * 100 < getDoubleProperty("seller.probability.no.stock");
    }

    /**
     * Berechnet das Intervall für Bestandsauffüllung.
     * Nutzt Normalverteilung für realistische Auffüllungszeiten
     * @return Refresh-Intervall in Millisekunden
     */
    public static long getRefreshInterval() {
        return getNormalDistributionValue(
                getLongProperty("seller.refresh.interval.mean.ms"),
                getLongProperty("seller.refresh.interval.stddev.ms")
        );
    }

    /**
     * Liest einen Long-Wert aus den Properties
     * @param key Property-Schlüssel
     * @return Long-Wert
     * @throws NumberFormatException wenn Wert nicht als Long parsebar ist
     */
    public static long getLongProperty(String key) {
        return Long.parseLong(properties.getProperty(key));
    }

    /**
     * Liest einen Double-Wert aus den Properties
     * @param key Property-Schlüssel
     * @return Double-Wert
     * @throws NumberFormatException wenn Wert nicht als Double parsebar ist
     */
    public static double getDoubleProperty(String key) {
        return Double.parseDouble(properties.getProperty(key));
    }

   /**
     * Lädt eine alternative Konfigurationsdatei für Tests.
     * @param configPath Pfad zur Test-Konfiguration
     */
    public static void loadTestConfig(String configPath) {
        properties.clear(); // Lösche aktuelle Config
        try (InputStream input = ConfigurationManager.class.getClassLoader()
                .getResourceAsStream(configPath)) {
            if (input == null) {
                throw new RuntimeException("Test-Konfigurationsdatei nicht gefunden: " + configPath);
            }
            properties.load(input);
            LOGGER.info("Test-Konfiguration geladen: " + configPath);
        } catch (IOException e) {
            throw new RuntimeException("Konnte Test-Konfiguration nicht laden", e);
        }
    }
}