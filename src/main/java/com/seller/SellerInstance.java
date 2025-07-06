package com.seller;

import com.common.*;
import org.zeromq.ZContext;
import org.zeromq.ZMQ;
import org.zeromq.SocketType;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.*;

public class SellerInstance {
    private static final Logger LOGGER = Logger.getLogger(SellerInstance.class.getName());
    private static final int MAX_STOCK = 5;

    private final String sellerId;
    private final int port;
    private final Map<String, Integer> inventory = new ConcurrentHashMap<>();
    private final Random random = new Random();
    private final Timer inventoryTimer;
    private volatile boolean isRunning = true;

    public SellerInstance(String sellerId, int port) {
        this.sellerId = sellerId;
        this.port = port;
        this.inventoryTimer = new Timer("InventoryRefresher-" + sellerId);
        initInventory();
        startInventoryRefresher();
    }

    private void initInventory() {
        inventory.put("apple", 1);
        inventory.put("banana", 1);
        inventory.put("pear", 1);
        inventory.put("pumpkin", 1);
        inventory.put("socks", 1);
        LOGGER.info("Verkäufer " + sellerId + " - Initialer Bestand: " + formatInventory());
    }

    private String formatInventory() {
        StringBuilder sb = new StringBuilder();
        inventory.forEach((k, v) -> sb.append(k).append(":").append(v).append(", "));
        if (sb.length() > 2) sb.setLength(sb.length() - 2);
        return sb.toString();
    }

    private void startInventoryRefresher() {
        inventoryTimer.scheduleAtFixedRate(new TimerTask() {
            @Override
            public void run() {
                refreshInventory();
            }
        }, ConfigurationManager.getRefreshInterval(), ConfigurationManager.getRefreshInterval());
    }

    private void refreshInventory() {
        List<String> products = new ArrayList<>(inventory.keySet());
        boolean changed = false;

        for (int i = 0; i < random.nextInt(3) + 1 && !products.isEmpty(); i++) {
            String product = products.remove(random.nextInt(products.size()));
            int currentStock = inventory.get(product);

            if (currentStock < MAX_STOCK) {
                int newStock = Math.min(currentStock + random.nextInt(3) + 1, MAX_STOCK);
                inventory.put(product, newStock);
                changed = true;
            }
        }

        if (changed) {
            LOGGER.info("Bestand aufgefüllt für " + sellerId + ": " + formatInventory());
        }
    }

    public void start() {
        LOGGER.info("Verkäufer " + sellerId + " startet auf Port " + port);

        try (ZContext context = new ZContext()) {
            ZMQ.Socket socket = context.createSocket(SocketType.REP);
            socket.bind("tcp://*:" + port);
            socket.setReceiveTimeOut(1000); // Für sauberes Beenden

            LOGGER.info("Verkäufer " + sellerId + " ist bereit für eingehende Anfragen");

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

    private void logRequest(ProductRequest request) {
        LOGGER.info("════ ANFRAGE ════ " + sellerId + " | Order-ID: " + request.orderId + " | Aktion: " + request.action + " | Produkt: " + request.productId);
    }

    private void logResponse(ProductResponse response) {
        LOGGER.info("Antwort von Verkäufer " + sellerId + ": Bestellung=" + response.orderId +
                ", Produkt=" + response.productId + ", Status=" + (response.success ? "ERFOLGREICH" : "FEHLGESCHLAGEN") +
                ", Nachricht=" + response.message);
    }

    private ProductResponse processRequest(ProductRequest request) {
        // Simulierte Fehler
        if (!ConfigurationManager.willReceiveMessage()) {
            LOGGER.warning("SIMULIERTER FEHLER: Nachrichtenverlust bei Verkäufer " + sellerId);
            return null;
        }

        if (ConfigurationManager.willSimulateCrash()) {
            LOGGER.warning("SIMULIERTER FEHLER: System Crash bei Verkäufer " + sellerId);
            return null;
        }

        try {
            Thread.sleep(ConfigurationManager.getProcessingTime());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }

        ProductResponse response = "cancel".equals(request.action) ?
                handleCancellation(request) : handleReservation(request);

        if (ConfigurationManager.willProcessWithoutConfirm()) {
            LOGGER.warning("SIMULIERTER FEHLER: Keine Bestätigung von Verkäufer " + sellerId);
            return null;
        }

        return response;
    }

    private ProductResponse handleCancellation(ProductRequest request) {
        inventory.computeIfPresent(request.productId, (k, v) -> v + 1);
        LOGGER.info("Stornierung für Produkt " + request.productId + " verarbeitet");
        return new ProductResponse(request.orderId, request.productId, true, "Reservierung storniert");
    }

    private ProductResponse handleReservation(ProductRequest request) {
        if (ConfigurationManager.hasNoStock()) {
            LOGGER.warning("SIMULIERTER FEHLER bei Verkäufer " + sellerId + ": Bestandssystem nicht verfügbar für " +
                    request.productId + " (tatsächlicher Bestand: " + inventory.getOrDefault(request.productId, 0) + ")");
            return new ProductResponse(request.orderId, request.productId, false, "SIMULIERT: Bestandssystem nicht erreichbar");
        }

        int stock = inventory.getOrDefault(request.productId, 0);
        if (stock > 0) {
            inventory.put(request.productId, stock - 1);
            LOGGER.info("ERFOLGREICHE RESERVIERUNG bei Verkäufer " + sellerId + ": Produkt=" + request.productId +
                    ", Bestand=" + stock + "->" + (stock - 1));
            return new ProductResponse(request.orderId, request.productId, true, "Produkt reserviert von " + sellerId);
        } else {
            LOGGER.warning("ECHTER BESTANDSFEHLER bei Verkäufer " + sellerId + ": Produkt " + request.productId + " ausverkauft");
            return new ProductResponse(request.orderId, request.productId, false, "ECHT: Produkt ausverkauft");
        }
    }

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