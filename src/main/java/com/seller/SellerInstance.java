package com.seller;

import com.common.*;
import org.zeromq.ZContext;
import org.zeromq.ZMQ;
import org.zeromq.SocketType;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.*;

/**
 * Seller-Instanz mit 2-Phasen Inventory System
 * Phase 1: Reservierung (blocking inventory)
 * Phase 2: Versand-Bestätigung (final stock reduction)
 */
public class SellerInstance {
    private static final Logger LOGGER = Logger.getLogger(SellerInstance.class.getName());
    private static final int MAX_STOCK = 5;

    private final String sellerId;
    private final int port;

    // 2-Phasen Inventory System
    private final Map<String, Integer> totalStock = new ConcurrentHashMap<>();    // Gesamtbestand
    private final Map<String, Integer> reservedStock = new ConcurrentHashMap<>(); // Reservierte Mengen

    private final Random random = new Random();
    private final Timer inventoryTimer;
    private volatile boolean isRunning = true;

    private final Map<String, Long> reservationTimestamps = new ConcurrentHashMap<>();
    private static final long RESERVATION_TIMEOUT_MS = 120000; // 2 Minuten

    public SellerInstance(String sellerId, int port) {
        this.sellerId = sellerId;
        this.port = port;
        this.inventoryTimer = new Timer("InventoryRefresher-" + sellerId);
        initInventory();
        startInventoryRefresher();
    }

    /**
     * Initialisiert den Produktbestand mit Startwerten
     */
    private void initInventory() {
        totalStock.put("apple", 2);
        totalStock.put("banana", 2);
        totalStock.put("pear", 2);
        totalStock.put("pumpkin", 2);
        totalStock.put("socks", 2);

        // Reservierungen starten bei 0
        reservedStock.put("apple", 0);
        reservedStock.put("banana", 0);
        reservedStock.put("pear", 0);
        reservedStock.put("pumpkin", 0);
        reservedStock.put("socks", 0);

        LOGGER.info("Verkäufer " + sellerId + " - Initialer Bestand: " + formatInventory());
    }

    /**
     * Berechnet verfügbaren Bestand (Total - Reserved)
     */
    private int getAvailableStock(String productId) {
        int total = totalStock.getOrDefault(productId, 0);
        int reserved = reservedStock.getOrDefault(productId, 0);
        return total - reserved;
    }

    /**
     * Formatiert den aktuellen Bestand für Logging
     */
    private String formatInventory() {
        StringBuilder sb = new StringBuilder();
        for (String product : totalStock.keySet()) {
            int total = totalStock.get(product);
            int reserved = reservedStock.getOrDefault(product, 0);
            int available = total - reserved;

            sb.append(product).append(":").append(available);
            if (reserved > 0) {
                sb.append("(+").append(reserved).append("res)");
            }
            sb.append(", ");
        }
        if (sb.length() > 2) sb.setLength(sb.length() - 2);
        return sb.toString();
    }

    /**
     * Startet Timer für periodische Bestandsauffüllung
     */
    private void startInventoryRefresher() {
        inventoryTimer.scheduleAtFixedRate(new TimerTask() {
            @Override
            public void run() {
                refreshInventory();
                cleanupExpiredReservations(); // ← NEU: Cleanup
            }
        }, ConfigurationManager.getRefreshInterval(), ConfigurationManager.getRefreshInterval());
    }

    /**
     * Räumt abgelaufene Reservierungen auf (löst Dead-End Problem)
     */
    private void cleanupExpiredReservations() {
        long now = System.currentTimeMillis();
        boolean cleaned = false;

        for (String product : new ArrayList<>(reservedStock.keySet())) {
            Long timestamp = reservationTimestamps.get(product);
            if (timestamp != null && (now - timestamp > RESERVATION_TIMEOUT_MS)) {
                int expiredReservations = reservedStock.getOrDefault(product, 0);
                if (expiredReservations > 0) {
                    reservedStock.put(product, 0);
                    reservationTimestamps.remove(product);
                    cleaned = true;

                    LOGGER.warning("RESERVATION TIMEOUT: " + expiredReservations + "x " + product +
                            " Reservierungen verfallen (Dead-End Prevention)");
                }
            }
        }

        if (cleaned) {
            LOGGER.info("🧹 Cleanup abgeschlossen - Neuer Bestand: " + formatInventory());
        }
    }

    /**
     * Füllt zufällig 1-3 Produkte auf (nur Total Stock, nicht Reserved)
     */
    private void refreshInventory() {
        List<String> products = new ArrayList<>(totalStock.keySet());
        boolean changed = false;
        List<String> refilled = new ArrayList<>();

        for (int i = 0; i < random.nextInt(3) + 1 && !products.isEmpty(); i++) {
            String product = products.remove(random.nextInt(products.size()));
            int currentTotal = totalStock.get(product);

            if (currentTotal < MAX_STOCK) {
                int oldTotal = currentTotal;
                int newTotal = Math.min(currentTotal + random.nextInt(3) + 1, MAX_STOCK);
                totalStock.put(product, newTotal);

                int reserved = reservedStock.getOrDefault(product, 0);
                refilled.add(product + "(" + oldTotal + "→" + newTotal + ", res:" + reserved + ")");
                changed = true;
            }
        }

        if (changed) {
            LOGGER.info("═══ BESTAND AUFGEFÜLLT ═══");
            LOGGER.info("   Seller: " + sellerId);
            LOGGER.info("   Aufgefüllt: " + String.join(", ", refilled));
            LOGGER.info("   Gesamtbestand: " + formatInventory());
            LOGGER.info("═══════════════════════");
        }
    }

    /**
     * Hauptschleife des Sellers
     */
    public void start() {
        LOGGER.info("Verkäufer " + sellerId + " startet auf Port " + port);

        try (ZContext context = new ZContext()) {
            ZMQ.Socket socket = context.createSocket(SocketType.REP);
            socket.bind("tcp://*:" + port);
            socket.setReceiveTimeOut(1000);

            LOGGER.info("Verkäufer " + sellerId + " ist bereit für 2-Phasen-Anfragen (Reserve/Ship/Cancel)");

            while (isRunning && !Thread.currentThread().isInterrupted()) {
                String msg = socket.recvStr();
                if (msg == null) continue;

                try {
                    ProductRequest request = MessageSerializer.deserializeRequest(msg);
                    logRequest(request);

                    ProductResponse response = processRequest(request);

                    if (response != null) {
                        socket.send(MessageSerializer.serialize(response));
                        logResponse(response);
                    } else {
                        socket.send("ERROR");
                    }
                } catch (Exception e) {
                    LOGGER.warning("Fehler bei Anfrage: " + e.getMessage());
                    socket.send("ERROR");
                }
            }
        }
    }

    /**
     * Loggt eingehende Anfragen mit 2-Phasen-Information
     */
    private void logRequest(ProductRequest request) {
        LOGGER.info("════ ANFRAGE EMPFANGEN ════");
        LOGGER.info("   Seller: " + sellerId);
        LOGGER.info("   Order-ID: " + request.orderId);
        LOGGER.info("   Produkt: " + request.productId);
        LOGGER.info("   Menge: " + request.quantity);
        LOGGER.info("   Aktion: " + request.action);
        LOGGER.info("   Bestand: " + formatInventory());
    }

    /**
     * Loggt ausgehende Antworten
     */
    private void logResponse(ProductResponse response) {
        if (response.success()) {
            LOGGER.info("   ✅ ERFOLG: " + response.message());
        } else {
            LOGGER.warning("   ✗ FEHLER: " + response.message());
        }
        LOGGER.info("   Neuer Bestand: " + formatInventory());
        LOGGER.info("════════════════════════");
    }

    /**
     * Verarbeitet eine Produktanfrage mit 2-Phasen-System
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

        // Route basierend auf Aktion
        ProductResponse response = switch (request.action) {
            case "order" -> handleReservation(request);     // Phase 1: Reservierung
            case "ship" -> handleShipment(request);         // Phase 2: Finale Lieferung
            case "cancel" -> handleCancellation(request);   // Rollback
            default -> new ProductResponse(request.orderId, request.productId, false,
                    "Unbekannte Aktion: " + request.action);
        };

        // Simuliere fehlende Bestätigung
        if (ConfigurationManager.willProcessWithoutConfirm()) {
            LOGGER.warning("SIMULIERTER FEHLER: Keine Bestätigung von Verkäufer " + sellerId);
            return null;
        }

        return response;
    }

    /**
     * PHASE 1: Reservierung - Ware wird nur reserviert, nicht final abgezogen
     */
    private ProductResponse handleReservation(ProductRequest request) {
        if (ConfigurationManager.hasNoStock()) {
            LOGGER.warning("SIMULIERTER FEHLER bei Verkäufer " + sellerId + ": Bestandssystem nicht verfügbar für " +
                    request.quantity + "x " + request.productId);
            return new ProductResponse(request.orderId, request.productId, false,
                    "SIMULIERT: Bestandssystem nicht erreichbar");
        }

        int availableStock = getAvailableStock(request.productId);

        if (availableStock >= request.quantity) {
            // Reservierung erfolgreich - erhöhe Reserved Stock
            reservedStock.merge(request.productId, request.quantity, Integer::sum);

            reservationTimestamps.put(request.productId, System.currentTimeMillis());

            LOGGER.info("RESERVIERUNG ERFOLGREICH bei Verkäufer " + sellerId + ": " +
                    request.quantity + "x " + request.productId + " reserviert " +
                    "(Verfügbar: " + availableStock + " → " + (availableStock - request.quantity) + ")" +
                    "(Timeout in " + (RESERVATION_TIMEOUT_MS / 1000) + "s)");

            return new ProductResponse(request.orderId, request.productId, true,
                    request.quantity + "x " + request.productId + " reserviert von " + sellerId);
        } else {
            // Nicht genug verfügbarer Bestand
            if (availableStock > 0) {
                LOGGER.warning("TEILWEISE BESTANDSFEHLER bei Verkäufer " + sellerId + ": " +
                        "Nur " + availableStock + "x " + request.productId + " verfügbar, " +
                        request.quantity + "x angefragt");
                return new ProductResponse(request.orderId, request.productId, false,
                        "ECHT: Nur " + availableStock + "x " + request.productId + " verfügbar (angefragt: " + request.quantity + "x)");
            } else {
                LOGGER.warning("ECHTER BESTANDSFEHLER bei Verkäufer " + sellerId + ": " +
                        "Produkt " + request.productId + " komplett ausverkauft");
                return new ProductResponse(request.orderId, request.productId, false,
                        "ECHT: Produkt " + request.productId + " ausverkauft");
            }
        }
    }

    /**
     * PHASE 2: Versand-Bestätigung - Finale Stock-Reduktion
     */
    private ProductResponse handleShipment(ProductRequest request) {
        int currentReserved = reservedStock.getOrDefault(request.productId, 0);

        if (currentReserved >= request.quantity) {
            // Versand bestätigen: Reduziere Total Stock und Reserved Stock
            totalStock.merge(request.productId, -request.quantity, Integer::sum);
            reservedStock.merge(request.productId, -request.quantity, Integer::sum);

            if (reservedStock.getOrDefault(request.productId, 0) == 0) {
                reservationTimestamps.remove(request.productId);
            }

            LOGGER.info("VERSAND BESTÄTIGT bei Verkäufer " + sellerId + ": " +
                    request.quantity + "x " + request.productId + " final versandt " +
                    "(Reserved: " + currentReserved + " → " + (currentReserved - request.quantity) + ")");

            return new ProductResponse(request.orderId, request.productId, true,
                    request.quantity + "x " + request.productId + " versandt von " + sellerId);
        } else {
            LOGGER.warning("VERSAND-FEHLER bei Verkäufer " + sellerId + ": " +
                    "Nur " + currentReserved + "x " + request.productId + " reserviert, " +
                    request.quantity + "x versandt angefragt");
            return new ProductResponse(request.orderId, request.productId, false,
                    "Fehler: Nur " + currentReserved + "x " + request.productId + " war reserviert");
        }
    }

    /**
     * ROLLBACK: Stornierung - Gib Reserved Stock frei
     */
    private ProductResponse handleCancellation(ProductRequest request) {
        int currentReserved = reservedStock.getOrDefault(request.productId, 0);
        int cancelQuantity = Math.min(request.quantity, currentReserved);

        if (cancelQuantity > 0) {
            reservedStock.merge(request.productId, -cancelQuantity, Integer::sum);

            if (reservedStock.getOrDefault(request.productId, 0) == 0) {
                reservationTimestamps.remove(request.productId);
            }

            LOGGER.info("STORNIERUNG VERARBEITET bei Verkäufer " + sellerId + ": " +
                    cancelQuantity + "x " + request.productId + " Reservierung aufgehoben " +
                    "(Reserved: " + currentReserved + " → " + (currentReserved - cancelQuantity) + ")");
        }

        return new ProductResponse(request.orderId, request.productId, true,
                "Reservierung von " + cancelQuantity + "x " + request.productId + " storniert");
    }

    /**
     * Stoppt den Seller sauber
     */
    public void stop() {
        isRunning = false;
        inventoryTimer.cancel();
        LOGGER.info("Verkäufer " + sellerId + " wurde beendet");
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