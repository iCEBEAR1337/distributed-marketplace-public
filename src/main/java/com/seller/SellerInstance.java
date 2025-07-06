package com.seller;

import com.common.*;
import org.zeromq.ZContext;
import org.zeromq.ZMQ;
import org.zeromq.SocketType;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.*;

/**
 * Seller-Instanz im verteilten Marketplace-System.
 * Verwaltet einen Produktbestand und bearbeitet Reservierungs- und
 * Stornierungsanfragen vom Marketplace.
 * <p>
 * Simuliert verschiedene Fehlerszenarien basierend auf Konfiguration
 * für realistische Tests des verteilten Systems.
 */
public class SellerInstance {
    private static final Logger LOGGER = Logger.getLogger(SellerInstance.class.getName());
    private static final int MAX_STOCK = 5;

    private final String sellerId;
    private final int port;
    private final Map<String, Integer> inventory = new ConcurrentHashMap<>(); // Thread-sichere Map für Produktbestände
    private final Random random = new Random();
    private final Timer inventoryTimer; // Timer für automatische Bestandsauffüllung
    private volatile boolean isRunning = true;

    /**
     * Konstruktor initialisiert Seller mit ID und Port.
     * Startet automatisch die Bestandsverwaltung.
     *
     * @param sellerId Eindeutige ID des Sellers (z.B. "Seller1")
     * @param port     Port für eingehende Verbindungen
     */
    public SellerInstance(String sellerId, int port) {
        this.sellerId = sellerId;
        this.port = port;
        this.inventoryTimer = new Timer("InventoryRefresher-" + sellerId);
        initInventory();
        startInventoryRefresher();
    }

    /**
     * Initialisiert den Produktbestand mit Startwerten.
     * Jedes Produkt beginnt mit Bestand 1.
     */
    private void initInventory() {
        inventory.put("apple", 1);
        inventory.put("banana", 1);
        inventory.put("pear", 1);
        inventory.put("pumpkin", 1);
        inventory.put("socks", 1);
        LOGGER.info("Verkäufer " + sellerId + " - Initialer Bestand: " + formatInventory());
    }

    /**
     * Formatiert den aktuellen Bestand für Logging.
     *
     * @return String-Darstellung des Bestands
     */
    private String formatInventory() {
        StringBuilder sb = new StringBuilder();
        inventory.forEach((k, v) -> sb.append(k).append(":").append(v).append(", "));
        if (sb.length() > 2) sb.setLength(sb.length() - 2);
        return sb.toString();
    }

    /**
     * Startet Timer für periodische Bestandsauffüllung.
     * Intervall wird aus Konfiguration gelesen.
     */
    private void startInventoryRefresher() {
        inventoryTimer.scheduleAtFixedRate(new TimerTask() {
            @Override
            public void run() {
                refreshInventory();
            }
        }, ConfigurationManager.getRefreshInterval(), ConfigurationManager.getRefreshInterval());
    }

    /**
     * Füllt zufällig 1-3 Produkte auf.
     * Simuliert realistische Warennachlieferung.
     */
    private void refreshInventory() {
        List<String> products = new ArrayList<>(inventory.keySet());
        boolean changed = false;

        for (int i = 0; i < random.nextInt(3) + 1 && !products.isEmpty(); i++) {  // Wähle zufällig 1-3 Produkte zum Auffüllen
            String product = products.remove(random.nextInt(products.size())); // Entferne gewähltes Produkt aus Liste, um Duplikate zu vermeiden
            int currentStock = inventory.get(product);

            if (currentStock < MAX_STOCK) { // Fülle nur auf, wenn unter Maximum
                int newStock = Math.min(currentStock + random.nextInt(3) + 1, MAX_STOCK);
                inventory.put(product, newStock);
                changed = true;
            }
        }
        if (changed) { // Logge nur bei tatsächlicher Änderung
            LOGGER.info("Bestand aufgefüllt für " + sellerId + ": " + formatInventory());
        }
    }

    /**
     * Hauptschleife des Sellers.
     * Wartet auf eingehende Anfragen und verarbeitet diese.
     */
    public void start() {
        LOGGER.info("Verkäufer " + sellerId + " startet auf Port " + port);

        try (ZContext context = new ZContext()) {
            ZMQ.Socket socket = context.createSocket(SocketType.REP); // REP-Socket für Request-Reply Pattern
            socket.bind("tcp://*:" + port);
            socket.setReceiveTimeOut(1000); // Für sauberes Beenden

            LOGGER.info("Verkäufer " + sellerId + " ist bereit für eingehende Anfragen");

            while (isRunning && !Thread.currentThread().isInterrupted()) { // Blockierendes Warten auf Nachrichten
                String msg = socket.recvStr();
                if (msg == null) continue; // Timeout, prüfe isRunning

                try {
                    ProductRequest request = MessageSerializer.deserializeRequest(msg); // Deserialisiere Anfrage
                    logRequest(request);

                    ProductResponse response = processRequest(request); // Verarbeite mit Fehlersimulation

                    if (response != null) {
                        socket.send(MessageSerializer.serialize(response)); // Normale Antwort
                        logResponse(response);
                    } else {
                        socket.send("ERROR"); // Simulierter Fehler
                    }
                } catch (Exception e) {
                    LOGGER.warning("Fehler bei Anfrage: " + e.getMessage()); // Ungültige Anfrage oder interner Fehler
                    socket.send("ERROR");
                }
            }
        }
    }

    /**
     * Loggt eingehende Anfragen für Debugging.
     *
     * @param request Empfangene Anfrage
     */
    private void logRequest(ProductRequest request) {
        LOGGER.info("════ ANFRAGE ════ " + sellerId + " | Order-ID: " + request.orderId + " | Aktion: " + request.action + " | Produkt: " + request.productId);
    }

    /**
     * Loggt ausgehende Antworten für Debugging.
     *
     * @param response Gesendete Antwort
     */
    private void logResponse(ProductResponse response) {
        LOGGER.info("Antwort von Verkäufer " + sellerId + ": Bestellung=" + response.orderId() +
                ", Produkt=" + response.productId() + ", Status=" + (response.success() ? "ERFOLGREICH" : "FEHLGESCHLAGEN") +
                ", Nachricht=" + response.message());
    }

    /**
     * Verarbeitet eine Produktanfrage mit Fehlersimulation.
     * Simuliert verschiedene Fehlerszenarien basierend auf Konfiguration.
     *
     * @param request Zu verarbeitende Anfrage
     * @return Response oder null bei simuliertem Fehler
     */
    private ProductResponse processRequest(ProductRequest request) {
        // Simuliere Nachrichtenverlust
        if (!ConfigurationManager.willReceiveMessage()) {
            LOGGER.warning("SIMULIERTER FEHLER: Nachrichtenverlust bei Verkäufer " + sellerId);
            return null;
        }
        // Simuliere System-Crash
        if (ConfigurationManager.willSimulateCrash()) {
            LOGGER.warning("SIMULIERTER FEHLER: System Crash bei Verkäufer " + sellerId);
            return null;
        }
        // Simuliere Verarbeitungszeit
        try {
            Thread.sleep(ConfigurationManager.getProcessingTime());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }

        ProductResponse response = "cancel".equals(request.action) ? // Verarbeite nach Aktionstyp
                handleCancellation(request) : handleReservation(request);
        // Simuliere fehlende Bestätigung
        if (ConfigurationManager.willProcessWithoutConfirm()) {
            LOGGER.warning("SIMULIERTER FEHLER: Keine Bestätigung von Verkäufer " + sellerId);
            return null;
        }

        return response;
    }

    /**
     * Verarbeitet eine Stornierungsanfrage.
     * Erhöht den Bestand des stornierten Produkts.
     * @param request Stornierungsanfrage
     * @return Erfolgreiche Response
     */
    private ProductResponse handleCancellation(ProductRequest request) {
        inventory.computeIfPresent(request.productId, (k, v) -> v + 1);  // Erhöhe Bestand um 1 wenn Produkt existiert
        LOGGER.info("Stornierung für Produkt " + request.productId + " verarbeitet");
        return new ProductResponse(request.orderId, request.productId, true, "Reservierung storniert");
    }

    /**
     * Verarbeitet eine Reservierungsanfrage.
     * Prüft Bestand und simuliert ggf. technische Fehler.
     * @param request Reservierungsanfrage
     * @return Response mit Erfolg oder Fehlermeldung
     */
    private ProductResponse handleReservation(ProductRequest request) {
        if (ConfigurationManager.hasNoStock()) { // Simuliere technisches Problem beim Bestandszugriff
            LOGGER.warning("SIMULIERTER FEHLER bei Verkäufer " + sellerId + ": Bestandssystem nicht verfügbar für " +
                    request.productId + " (tatsächlicher Bestand: " + inventory.getOrDefault(request.productId, 0) + ")");
            return new ProductResponse(request.orderId, request.productId, false, "SIMULIERT: Bestandssystem nicht erreichbar");
        }
        int stock = inventory.getOrDefault(request.productId, 0); // Echte Bestandsprüfung
        if (stock > 0) { // Bestand vorhanden - reserviere
            inventory.put(request.productId, stock - 1);
            LOGGER.info("ERFOLGREICHE RESERVIERUNG bei Verkäufer " + sellerId + ": Produkt=" + request.productId +
                    ", Bestand=" + stock + "->" + (stock - 1));
            return new ProductResponse(request.orderId, request.productId, true, "Produkt reserviert von " + sellerId);
        } else { // Kein Bestand - echter Fehler
            LOGGER.warning("ECHTER BESTANDSFEHLER bei Verkäufer " + sellerId + ": Produkt " + request.productId + " ausverkauft");
            return new ProductResponse(request.orderId, request.productId, false, "ECHT: Produkt ausverkauft");
        }
    }

    /**
     * Stoppt den Seller sauber.
     * Beendet Timer und Hauptschleife.
     */
    public void stop() {
        isRunning = false;
        inventoryTimer.cancel();
    }

    public static void main(String[] args) {
        if (args.length != 2) {
            System.err.println("Usage: SellerInstance <SellerId> <Port>");
            System.exit(1);
        }

        String id = args[0];
        int port = Integer.parseInt(args[1]);

        SellerInstance seller = new SellerInstance(id, port);
        Runtime.getRuntime().addShutdownHook(new Thread(seller::stop));
        seller.start();
    }
}