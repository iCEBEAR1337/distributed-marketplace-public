package com.seller;

import com.common.*;
import org.zeromq.ZContext;
import org.zeromq.ZMQ;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.*;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.logging.Formatter;

public class SellerInstance {
    private static final int MIN_STOCK = 0;
    private static final int MAX_STOCK = 5;
    private static final int REFRESH_INTERVAL_MS = 10000; // 10 Sekunden
    private Timer inventoryTimer;

    private static final Logger LOGGER = Logger.getLogger(SellerInstance.class.getName());
    private static final DateTimeFormatter TIME_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");
    private static final int SIMULATED_CRASH_PROBABILITY = 10; // 10%

    private final String sellerId;
    private final int port;
    private final Map<String, Integer> inventory;
    private final Random random;
    private volatile boolean isRunning;

    static {
        // Konfiguriere das Root-Logger
        Logger rootLogger = Logger.getLogger("");
        rootLogger.setLevel(Level.INFO);

        // Entferne bestehende Handler
        for (Handler handler : rootLogger.getHandlers()) {
            rootLogger.removeHandler(handler);
        }

        // Füge einen neuen ConsoleHandler hinzu
        ConsoleHandler consoleHandler = new ConsoleHandler();
        consoleHandler.setFormatter(new Formatter() {
            @Override
            public String format(LogRecord record) {
                return String.format("[%s] %s - %s%n",
                        LocalDateTime.now().format(TIME_FORMATTER),
                        record.getLevel(),
                        record.getMessage()
                );
            }
        });
        consoleHandler.setLevel(Level.INFO);
        rootLogger.addHandler(consoleHandler);
    }

    public SellerInstance(String sellerId, int port) {
        this.sellerId = sellerId;
        this.port = port;
        this.inventory = new ConcurrentHashMap<>();
        this.random = new Random();
        this.isRunning = true;
        this.inventoryTimer = new Timer("InventoryRefresher-" + sellerId);
        initInventory();
        startInventoryRefresher();
    }

    private void startInventoryRefresher() {
        inventoryTimer.scheduleAtFixedRate(new TimerTask() {
            @Override
            public void run() {
                refreshInventory();
            }
        }, REFRESH_INTERVAL_MS, REFRESH_INTERVAL_MS);
    }

    private void refreshInventory() {
        try {
            long refreshInterval = ConfigurationManager.getRefreshInterval();
            if (refreshInterval > 0) {
                Thread.sleep(refreshInterval);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        } catch (Exception e) {
            LOGGER.log(Level.WARNING, "Fehler beim Abrufen des Aktualisierungsintervalls", e);
            try {
                Thread.sleep(1000); // 1 Sekunde als Fallback
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                return;
            }
        }

        try {
            List<String> products = new ArrayList<>(inventory.keySet());
            if (products.isEmpty()) {
                LOGGER.warning("Keine Produkte im Inventar gefunden");
                return;
            }

            // Wähle zufällig 1-3 Produkte aus
            int numProductsToUpdate = random.nextInt(3) + 1;
            boolean inventoryChanged = false;

            for (int i = 0; i < numProductsToUpdate && !products.isEmpty(); i++) {
                String product = products.get(random.nextInt(products.size()));
                int currentStock = inventory.get(product);

                // Nur auffüllen wenn der aktuelle Bestand unter dem Maximum liegt
                if (currentStock < MAX_STOCK) {
                    // Erhöhe den Bestand um 1-3 Einheiten, aber nicht über MAX_STOCK
                    int increase = random.nextInt(3) + 1;
                    int newStock = Math.min(currentStock + increase, MAX_STOCK);
                    inventory.put(product, newStock);
                    inventoryChanged = true;
                }
                products.remove(product); // Verhindere, dass das gleiche Produkt mehrmals gewählt wird
            }

            // Logge nur, wenn sich tatsächlich etwas geändert hat
            if (inventoryChanged) {
                LOGGER.info("Bestand aufgefüllt für " + sellerId + ": " + formatInventory());
            }
        } catch (Exception e) {
            LOGGER.log(Level.SEVERE, "Fehler bei der Aktualisierung des Inventars", e);
        }

    }

    public void stop() {
        isRunning = false;
        if (inventoryTimer != null) {
            inventoryTimer.cancel();
            inventoryTimer = null;
        }
        LOGGER.info(String.format("Stoppe Verkäufer %s...", sellerId));
    }

    private void initInventory() {
        inventory.put("apple", 1);
        inventory.put("banana", 1);
        inventory.put("pear", 1);
        inventory.put("pumpkin", 1);
        inventory.put("socks", 1);

        LOGGER.info(String.format("""
                        
                        ╔════════════════════════════════════════════════════
                        ║ Verkäufer %s - Initialer Bestand:
                        ║ %s
                        ╚════════════════════════════════════════════════════
                        """,
                sellerId,
                formatInventory()));
    }

    private String formatInventory() {
        return inventory.entrySet().stream()
                .map(e -> String.format("║ - %s: %d", e.getKey(), e.getValue()))
                .reduce("", (a, b) -> a + "\n" + b);
    }

    public void start() {
        LOGGER.info(String.format("Verkäufer %s startet auf Port %d", sellerId, port));

        try (ZContext context = new ZContext()) {
            ZMQ.Socket socket = context.createSocket(ZMQ.REP);  // Änderung von ROUTER zu REP
            socket.bind("tcp://*:" + port);
            LOGGER.info(String.format("Verkäufer %s ist bereit für eingehende Anfragen", sellerId));

            while (isRunning && !Thread.currentThread().isInterrupted()) {
                try {
                    String msg = socket.recvStr(ZMQ.DONTWAIT);  // Vereinfachter Empfang
                    if (msg == null) {
                        Thread.sleep(100);
                        continue;
                    }

                    ProductRequest request;
                    try {
                        request = MessageSerializer.deserializeRequest(msg);
                    } catch (IllegalArgumentException e) {
                        LOGGER.warning(String.format("Ungültige Anfrage empfangen: %s", msg));
                        socket.send("ERROR");
                        continue;
                    }


                    logRequest(request);
                    ProductResponse response = processRequest(request);

                    if (response != null) {
                        socket.send(MessageSerializer.serialize(response));
                        logResponse(response);
                    } else {
                        socket.send("ERROR");
                    }


                } catch (Exception e) {
                    LOGGER.log(Level.SEVERE, "Fehler bei der Verarbeitung der Anfrage", e);
                    try {
                        socket.send("ERROR");
                    } catch (Exception se) {
                        LOGGER.log(Level.SEVERE, "Fehler beim Senden der Fehlerantwort", se);
                    }
                }
            }
        }
    }


    private void logRequest(ProductRequest request) {
        LOGGER.info(String.format("""
                        
                        ╔════════════════════════════════════════════════════
                        ║ Neue Anfrage bei Verkäufer: %s
                        ║ Aktion: %s
                        ║ Bestellnummer: %s
                        ║ Produkt: %s
                        ╚════════════════════════════════════════════════════
                        """,
                sellerId,
                request.action,
                request.orderId,
                request.productId));
    }

    private void logResponse(ProductResponse response) {
        LOGGER.info(String.format("""
                        
                        ╔════════════════════════════════════════════════════
                        ║ Antwort von Verkäufer: %s
                        ║ Bestellnummer: %s
                        ║ Produkt: %s
                        ║ Status: %s
                        ║ Nachricht: %s
                        ║ Aktueller Bestand:
                        %s
                        ╚════════════════════════════════════════════════════
                        """,
                sellerId,
                response.orderId,
                response.productId,
                response.success ? "ERFOLGREICH" : "FEHLGESCHLAGEN",
                response.message,
                formatInventory()));
    }

    private ProductResponse processRequest(ProductRequest request) {
        // Simuliere Nachrichtenverlust
        if (!ConfigurationManager.willReceiveMessage()) {
            LOGGER.warning(String.format("""
                ╔════════════════════════════════════════════════════
                ║ SIMULIERTER FEHLER: Nachrichtenverlust
                ║ Verkäufer: %s
                ║ Nachricht wurde "nicht empfangen"
                ╚════════════════════════════════════════════════════
                """, sellerId));
            return null;
        }

        // Simuliere Crash
        if (ConfigurationManager.willSimulateCrash()) {
            LOGGER.warning(String.format("""
                ╔════════════════════════════════════════════════════
                ║ SIMULIERTER FEHLER: System Crash
                ║ Verkäufer: %s  
                ║ Nachricht empfangen aber System "abgestürzt"
                ╚════════════════════════════════════════════════════
                """, sellerId));
            return null;
        }

        // Simuliere Verarbeitung
        try {
            Thread.sleep(ConfigurationManager.getProcessingTime());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }

        // Verarbeite die Anfrage
        ProductResponse response;
        if ("cancel".equals(request.action)) {
            response = handleCancellation(request);
        } else {
            response = handleReservation(request);
        }

        // Simuliere fehlende Bestätigung
        if (ConfigurationManager.willProcessWithoutConfirm()) {
            LOGGER.warning(String.format("""
                
                ╔════════════════════════════════════════════════════
                ║ SIMULIERTER FEHLER: Keine Bestätigung
                ║ Verkäufer: %s
                ║ Anfrage wurde verarbeitet aber Antwort "verloren"
                ╚════════════════════════════════════════════════════
                """, sellerId));
            return null;
        }

        return response;
    }


    private ProductResponse handleCancellation(ProductRequest request) {
        inventory.computeIfPresent(request.productId, (key, value) -> value + 1);
        ProductResponse response = new ProductResponse(request.orderId, request.productId, true,
                "Reservierung storniert");

        LOGGER.info(String.format("Stornierung für Produkt %s verarbeitet", request.productId));
        return response;
    }

    private ProductResponse handleReservation(ProductRequest request) {
        // SIMULIERTER FEHLER: Technisches Problem beim Bestandszugriff
        if (ConfigurationManager.hasNoStock()) {
            LOGGER.warning(String.format("""
                ╔════════════════════════════════════════════════════
                ║ SIMULIERTER FEHLER bei Verkäufer %s
                ║ Typ: Technischer Fehler (Bestandssystem nicht verfügbar)
                ║ Produkt: %s
                ║ Tatsächlicher Bestand: %d
                ║ Fehler wird simuliert gemäß Konfiguration
                ╚════════════════════════════════════════════════════
                """,
                    sellerId,
                    request.productId,
                    inventory.getOrDefault(request.productId, 0)));

            return new ProductResponse(request.orderId, request.productId, false,
                    "SIMULIERT: Bestandssystem nicht erreichbar");
        }

        // ECHTE BESTANDSPRÜFUNG
        int stock = inventory.getOrDefault(request.productId, 0);
        if (stock > 0) {
            inventory.put(request.productId, stock - 1);
            LOGGER.info(String.format("""
                ╔════════════════════════════════════════════════════
                ║ ERFOLGREICHE RESERVIERUNG bei Verkäufer %s
                ║ Produkt: %s
                ║ Bestand vorher: %d
                ║ Bestand nachher: %d
                ╚════════════════════════════════════════════════════
                """,
                    sellerId,
                    request.productId,
                    stock,
                    stock - 1));

            return new ProductResponse(request.orderId, request.productId, true,
                    "Produkt reserviert von " + sellerId);
        } else {
            LOGGER.warning(String.format("""
                ╔════════════════════════════════════════════════════
                ║ ECHTER BESTANDSFEHLER bei Verkäufer %s
                ║ Typ: Geschäftlicher Fehler (Produkt ausverkauft)
                ║ Produkt: %s
                ║ Aktueller Bestand: 0
                ║ Keine Reservierung möglich
                ╚════════════════════════════════════════════════════
                """,
                    sellerId,
                    request.productId));

            return new ProductResponse(request.orderId, request.productId, false,
                    "ECHT: Produkt ausverkauft");
        }
    }

    public static void main(String[] args) {
        if (args.length != 2) {
            LOGGER.severe("Verwendung: SellerInstance <SellerId> <Port>");
            System.exit(1);
        }

        try {
            String id = args[0];
            int port = Integer.parseInt(args[1]);

            SellerInstance seller = new SellerInstance(id, port);
            Runtime.getRuntime().addShutdownHook(new Thread(seller::stop));
            seller.start();

        } catch (NumberFormatException e) {
            LOGGER.severe("Ungültiger Port-Parameter");
            System.exit(1);
        } catch (Exception e) {
            LOGGER.log(Level.SEVERE, "Fataler Fehler beim Starten des Verkäufers", e);
            System.exit(1);
        }
    }
}
