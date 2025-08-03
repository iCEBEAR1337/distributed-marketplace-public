package com.marketplace;

import com.common.*;
import org.zeromq.ZMQ;
import org.zeromq.ZContext;
import org.zeromq.SocketType;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.*;
import java.util.stream.Collectors;

/**
 * Marketplace-Instanz im verteilten System mit Concurrent Order-Verarbeitung
 * Empfängt Orders vom Generator und koordiniert die Produktreservierungen bei verschiedenen Sellers
 * Implementiert das SAGA-Pattern für verteilte Transaktionen mit paralleler Verarbeitung
 */
public class MarketplaceInstance {
    private static final Logger LOGGER = Logger.getLogger(MarketplaceInstance.class.getName());
    private static final int TIMEOUT_MS = 5000;
    private static final int MAX_RETRY_ATTEMPTS = 3; // Begrenzt die Anzahl der Versuche, Seller zu kontaktieren auf 3
    private static final int THREAD_POOL_SIZE = 10; // Für parallele Order-Verarbeitung

    private final String name;
    private final String bindAddress;
    private final String customerNotificationAddress;
    private final List<String> sellerAddresses;
    private final Random random = new Random();
    private volatile boolean isRunning = true;
    private ZMQ.Socket customerSocket;

    // Felder für Concurrency
    private final ExecutorService orderProcessor = Executors.newFixedThreadPool(THREAD_POOL_SIZE);
    private final AtomicInteger activeOrders = new AtomicInteger(0);
    private final AtomicInteger totalProcessedOrders = new AtomicInteger(0);
    private final Object LOGGER_LOCK = new Object(); // Für thread-sichere Logs

    public MarketplaceInstance(String name, String bindAddress, String customerNotificationAddress, List<String> sellerAddresses) {
        this.name = name;
        this.bindAddress = bindAddress;
        this.customerNotificationAddress = customerNotificationAddress;
        this.sellerAddresses = new ArrayList<>(sellerAddresses);
    }

    /**
     * Wählt zufällig eine Seller-Adresse aus der Liste
     * Thread-sicher durch immutable List
     */
    private String getRandomSellerAddress() {
        return sellerAddresses.get(random.nextInt(sellerAddresses.size()));
    }

    /**
     * Sendet eine Produktanfrage an einen spezifischen Seller
     * Jeder Thread erstellt eigenen ZContext für Thread-Sicherheit
     */
    private ProductResponse forwardOrderToSeller(ProductRequest request, String sellerAddress) {
        try (ZContext context = new ZContext()) {
            ZMQ.Socket socket = context.createSocket(SocketType.REQ);
            socket.setSendTimeOut(TIMEOUT_MS);
            socket.setReceiveTimeOut(TIMEOUT_MS);
            socket.connect(sellerAddress);

            String serializedRequest = MessageSerializer.serialize(request);
            socket.send(serializedRequest.getBytes(ZMQ.CHARSET));

            byte[] reply = socket.recv();
            if (reply == null) {
                return new ProductResponse(request.orderId, request.productId, false, "Timeout bei der Verkäuferanfrage");
            }

            String response = new String(reply, ZMQ.CHARSET);
            if ("ERROR".equals(response)) {
                return new ProductResponse(request.orderId, request.productId, false, "Fehler bei der Verarbeitung durch den Verkäufer");
            }
            return MessageSerializer.deserializeResponse(response);
        }
    }

    /**
     * Versucht eine Produktanfrage bei verschiedenen Sellers
     * Thread-sichere Implementierung mit Order-ID Logging und Mengen-Unterstützung
     */
    private ProductResponse tryAllSellers(ProductRequest request) {
        Set<String> triedAddresses = new HashSet<>();

        logWithOrderId(request.orderId, "Suche Verkäufer für Produkt: " + request.productId + " (Menge: " + request.quantity + ")");

        for (int attempt = 0; attempt < MAX_RETRY_ATTEMPTS && triedAddresses.size() < sellerAddresses.size(); attempt++) {
            String sellerAddress = getRandomSellerAddress();
            if (triedAddresses.contains(sellerAddress)) {
                attempt--;
                continue;
            }
            triedAddresses.add(sellerAddress);

            String sellerName = extractSellerName(sellerAddress);
            logWithOrderId(request.orderId, "      → Anfrage an " + sellerName + " für " + request.quantity + "x " + request.productId);

            ProductResponse response = forwardOrderToSeller(request, sellerAddress);

            if (response.success()) {
                logWithOrderId(request.orderId, "      ✅ " + sellerName + " hat " + request.quantity + "x " + request.productId + " bestätigt");
                return response;
            } else {
                logWithOrderId(request.orderId, "      ❌ " + sellerName + ": " + response.message());
            }
        }
        return new ProductResponse(request.orderId, request.productId, false, "Kein Verkäufer konnte " + request.quantity + "x " + request.productId + " liefern");
    }

    /**
     * Extrahiert Seller-Namen aus Adresse für kompakte Logs
     */
    private String extractSellerName(String address) {
        try {
            int portStart = address.lastIndexOf(':');
            int port = Integer.parseInt(address.substring(portStart + 1));
            int sellerNum = port - 5554; // Port 5555 = Seller1
            return "Seller" + sellerNum;
        } catch (Exception e) {
            return address;
        }
    }

    /**
     * Thread-sichere Customer-Benachrichtigung
     */
    private void notifyCustomer(OrderResult orderResult) {
        try {
            String serializedResult = MessageSerializer.serializeOrderResult(orderResult);

            // Thread-sichere Socket-Verwendung durch synchronized
            synchronized (customerSocket) {
                boolean sent = customerSocket.send(serializedResult.getBytes(ZMQ.CHARSET), ZMQ.DONTWAIT);

                if (sent) {
                    String status = orderResult.success() ? "✅ ERFOLGREICH" : "❌ FEHLGESCHLAGEN";
                    logWithOrderId(orderResult.orderId(), "Customer benachrichtigt → " + status);
                } else {
                    logWithOrderId(orderResult.orderId(), "Fehler beim Senden der Customer-Benachrichtigung");
                }
            }
        } catch (Exception e) {
            LOGGER.log(Level.SEVERE, "Fehler beim Benachrichtigen des Customers für Order " + orderResult.orderId(), e);
        }
    }

    /**
     * Erstellt OrderResult mit Mengen-Information
     */
    private OrderResult createOrderResult(Order order, Map<String, ProductResponse> allResponses, boolean allSuccessful) {
        List<String> successfulProducts = allResponses.entrySet().stream()
                .filter(entry -> entry.getValue().success())
                .map(entry -> {
                    String product = entry.getKey();
                    int quantity = order.productQuantities().get(product);
                    return quantity > 1 ? product + "(" + quantity + "x)" : product;
                })
                .collect(Collectors.toList());

        List<String> failedProducts = allResponses.entrySet().stream()
                .filter(entry -> !entry.getValue().success())
                .map(entry -> {
                    String product = entry.getKey();
                    int quantity = order.productQuantities().get(product);
                    return quantity > 1 ? product + "(" + quantity + "x)" : product;
                })
                .collect(Collectors.toList());

        String message;
        if (allSuccessful) {
            message = "Bestellung mit " + order.getTotalItems() + " Items erfolgreich";
        } else {
            message = "Bestellung nicht vollständig verfügbar";
        }

        return new OrderResult(
                order.orderId(),
                allSuccessful,
                message,
                allSuccessful ? successfulProducts : new ArrayList<>(),
                failedProducts
        );
    }

    /**
     * Hauptschleife des Marketplace - MIT PARALLELVERARBEITUNG
     */
    public void start() {
        logMarketplaceStart();

        try (ZContext context = new ZContext()) {
            // Socket für eingehende Orders vom Generator
            ZMQ.Socket orderSocket = context.createSocket(SocketType.PULL);
            orderSocket.bind(bindAddress);
            orderSocket.setReceiveTimeOut(100); // Kurzer Timeout für responsive shutdown

            // Socket für ausgehende Benachrichtigungen an Customer
            customerSocket = context.createSocket(SocketType.PUSH);
            customerSocket.connect(customerNotificationAddress);

            LOGGER.info("🚀 " + name + " bereit für parallele Order-Verarbeitung (Thread-Pool: " + THREAD_POOL_SIZE + ")");

            while (isRunning && !Thread.currentThread().isInterrupted()) {
                String message = orderSocket.recvStr();
                if (message != null) {
                    // PARALLEL VERARBEITUNG!
                    orderProcessor.submit(() -> processOrderConcurrently(message));

                    // Performance-Metriken
                    int active = activeOrders.incrementAndGet();
                    int total = totalProcessedOrders.incrementAndGet();

                    if (active > 1) {
                        LOGGER.info("⚡ Concurrent Load: " + active + " aktive Orders (Total: " + total + ")");
                    }
                }
            }
        } finally {
            shutdownGracefully();
        }
    }

    /**
     * Thread-sichere Wrapper für Order-Verarbeitung
     */
    private void processOrderConcurrently(String message) {
        String orderId = "unknown";
        try {
            // Quick-Parse für Order-ID
            String[] parts = message.split("\\|\\|\\|");
            if (parts.length >= 1) {
                orderId = parts[0];
            }

            logWithOrderId(orderId, "Thread gestartet - " + name);
            processOrder(message);

        } catch (Exception e) {
            logWithOrderId(orderId, "Thread-Fehler: " + e.getMessage());
        } finally {
            int remaining = activeOrders.decrementAndGet();
            logWithOrderId(orderId, "Thread beendet - Verbleibend: " + remaining);
        }
    }

    /**
     * Verarbeitet eine empfangene Order - MIT 2-PHASEN SYSTEM
     */
    private void processOrder(String message) {
        try {
            Order order = MessageSerializer.deserializeOrder(message);

            logOrderReceived(order);

            List<ProductResponse> successfulReservations = new ArrayList<>();
            Map<String, ProductResponse> allResponses = new HashMap<>();
            boolean allSuccessful = true;

            // PHASE 1: Produktreservierungen
            logWithOrderId(order.orderId(), "Phase 1: Starte Produktreservierungen...");

            for (Map.Entry<String, Integer> entry : order.productQuantities().entrySet()) {
                String productId = entry.getKey();
                int quantity = entry.getValue();

                ProductRequest request = new ProductRequest(order.orderId(), productId, "order", quantity);
                ProductResponse response = tryAllSellers(request);
                allResponses.put(productId, response);

                if (response.success()) {
                    successfulReservations.add(response);
                    logWithOrderId(order.orderId(), "   ✅ " + quantity + "x " + productId + " → reserviert");
                } else {
                    allSuccessful = false;
                    logWithOrderId(order.orderId(), "   ❌ " + quantity + "x " + productId + " → " + response.message());
                }
            }

            // PHASE 2: SAGA Entscheidung
            if (allSuccessful) {
                // SAGA COMMIT: Bestätige Versand an alle Seller
                logSagaCommit(order.orderId(), order.productQuantities().size(), order.getTotalItems());

                logWithOrderId(order.orderId(), "Phase 2: Bestätige Versand an Seller...");
                confirmShipmentToSellers(order, successfulReservations);

            } else {
                // SAGA ROLLBACK: Storniere alle erfolgreichen Reservierungen
                logSagaRollback(order.orderId(), successfulReservations.size());

                logWithOrderId(order.orderId(), "Phase 2: Storniere Reservierungen...");
                for (ProductResponse successfulRes : successfulReservations) {
                    performRollback(order, successfulRes);
                }
            }

            // PHASE 3: Customer benachrichtigen
            OrderResult orderResult = createOrderResult(order, allResponses, allSuccessful);
            notifyCustomer(orderResult);

            logOrderSummary(order, allResponses, allSuccessful);

        } catch (Exception e) {
            LOGGER.log(Level.SEVERE, "Fehler bei der Verarbeitung der Bestellung", e);
        }
    }

    /**
     * NEUE METHODE: Bestätigt Versand an alle erfolgreichen Seller
     */
    private void confirmShipmentToSellers(Order order, List<ProductResponse> successfulReservations) {
        for (ProductResponse reservation : successfulReservations) {
            String sellerAddress = findSellerAddressFromResponse(reservation.message());
            if (sellerAddress == null) {
                sellerAddress = getRandomSellerAddress();
            }

            String sellerName = extractSellerName(sellerAddress);
            int quantity = order.productQuantities().get(reservation.productId());

            logWithOrderId(order.orderId(), "Bestätige Versand: " + quantity + "x " +
                    reservation.productId() + " an " + sellerName);

            ProductRequest shipRequest = new ProductRequest(order.orderId(),
                    reservation.productId(),
                    "ship",
                    quantity);
            ProductResponse shipResponse = forwardOrderToSeller(shipRequest, sellerAddress);

            if (shipResponse.success()) {
                logWithOrderId(order.orderId(), "      ✅ Versand bestätigt von " + sellerName);
            } else {
                logWithOrderId(order.orderId(), "      Versand-Bestätigung fehlgeschlagen bei " + sellerName);
                // In einem Produktivsystem würde hier ein Kompensations-Workflow starten
            }
        }
    }

    /**
     * Thread-sichere Logging-Methoden - ÜBERARBEITET für bessere Concurrent-Lesbarkeit
     */
    private void logWithOrderId(String orderId, String message) {
        synchronized (LOGGER_LOCK) {
            LOGGER.info("[" + orderId + "] " + message);
        }
    }

    private void logOrderReceived(Order order) {
        synchronized (LOGGER_LOCK) {
            StringBuilder orderLog = new StringBuilder();
            orderLog.append("\n[").append(order.orderId()).append("] ════════════════════════════════════════════════════════════\n")
                    .append("[").append(order.orderId()).append("] ORDER START - ").append(name).append(" | Items: ").append(order.getTotalItems()).append("\n")
                    .append("[").append(order.orderId()).append("] Produkte: ").append(order.getFormattedProducts()).append("\n")
                    .append("[").append(order.orderId()).append("] ════════════════════════════════════════════════════════════");
            LOGGER.info(orderLog.toString());
        }
    }

    private void logSagaCommit(String orderId, int productTypes, int totalItems) {
        synchronized (LOGGER_LOCK) {
            StringBuilder commitLog = new StringBuilder();
            commitLog.append("\n[").append(orderId).append("] SAGA COMMIT | ")
                    .append(productTypes).append(" Produkttypen | ")
                    .append(totalItems).append(" Items → Versand eingeleitet");
            LOGGER.info(commitLog.toString());
        }
    }

    private void logSagaRollback(String orderId, int rollbackCount) {
        synchronized (LOGGER_LOCK) {
            StringBuilder rollbackLog = new StringBuilder();
            rollbackLog.append("\n[").append(orderId).append("] SAGA ROLLBACK | ")
                    .append("Storniere ").append(rollbackCount).append(" Reservierungen");
            LOGGER.warning(rollbackLog.toString());
        }
    }

    /**
     * Rollback mit cancel-Aktion
     */
    private void performRollback(Order order, ProductResponse reservationToCancel) {
        String sellerAddress = findSellerAddressFromResponse(reservationToCancel.message());
        if (sellerAddress == null) {
            sellerAddress = getRandomSellerAddress();
        }

        String sellerName = extractSellerName(sellerAddress);
        int quantity = order.productQuantities().get(reservationToCancel.productId());

        logWithOrderId(order.orderId(), "Storniere Reservierung: " + quantity + "x " +
                reservationToCancel.productId() + " bei " + sellerName);

        ProductRequest cancelRequest = new ProductRequest(order.orderId(),
                reservationToCancel.productId(),
                "cancel",
                quantity);
        ProductResponse cancelResponse = forwardOrderToSeller(cancelRequest, sellerAddress);

        if (cancelResponse.success()) {
            logWithOrderId(order.orderId(), "      ✅ Stornierung bestätigt");
        } else {
            logWithOrderId(order.orderId(), "      ❌ Stornierungsfehler");
        }
    }

    private String findSellerAddressFromResponse(String responseMessage) {
        if (responseMessage != null && responseMessage.contains("Seller")) {
            try {
                String sellerPart = responseMessage.substring(responseMessage.lastIndexOf("Seller"));
                int sellerNum = Character.getNumericValue(sellerPart.charAt(6));
                int port = 5554 + sellerNum;
                return "tcp://localhost:" + port;
            } catch (Exception e) {
                return null;
            }
        }
        return null;
    }

    private void logOrderSummary(Order order, Map<String, ProductResponse> responses, boolean success) {
        long successCount = responses.values().stream().filter(ProductResponse::success).count();

        synchronized (LOGGER_LOCK) {
            StringBuilder summaryLog = new StringBuilder();
            summaryLog.append("\n[").append(order.orderId()).append("] ORDER END | ")
                    .append(success ? "✅ ERFOLGREICH" : "❌ FEHLGESCHLAGEN").append(" | ")
                    .append("Reserviert: ").append(successCount).append("/").append(responses.size()).append(" | ")
                    .append("Items: ").append(order.getTotalItems()).append(" | ")
                    .append(name).append("\n")
                    .append("[").append(order.orderId()).append("] ════════════════════════════════════════════════════════════");

            if (success) {
                LOGGER.info(summaryLog.toString());
            } else {
                LOGGER.warning(summaryLog.toString());
            }
        }
    }

    private void logMarketplaceStart() {
        synchronized (LOGGER_LOCK) {
            StringBuilder startLog = new StringBuilder();
            startLog.append("\nMARKETPLACE STARTUP\n")
                    .append("   Name: ").append(name).append("\n")
                    .append("   Bind-Adresse: ").append(bindAddress).append("\n")
                    .append("   Customer-Notifications: ").append(customerNotificationAddress).append("\n")
                    .append("   Thread-Pool Größe: ").append(THREAD_POOL_SIZE).append("\n")
                    .append("   Verfügbare Verkäufer: ").append(sellerAddresses.size()).append("\n")
                    .append("═══════════════════════════════════════");
            LOGGER.info(startLog.toString());
        }
    }

    private void shutdownGracefully() {
        LOGGER.info(name + " fährt herunter - warte auf Thread-Pool...");

        orderProcessor.shutdown();
        try {
            if (!orderProcessor.awaitTermination(10, TimeUnit.SECONDS)) {
                LOGGER.warning("Thread-Pool Timeout - erzwinge Shutdown");
                orderProcessor.shutdownNow();
            } else {
                LOGGER.info("Thread-Pool sauber beendet");
            }
        } catch (InterruptedException e) {
            orderProcessor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    public void stop() {
        synchronized (LOGGER_LOCK) {
            LOGGER.info("Marketplace " + name + " shutdown initiiert...");
            isRunning = false;
        }
    }

    public static void main(String[] args) {
        if (args.length < 4) {
            System.err.println("Usage: MarketplaceInstance <Name> <BindAddress> <CustomerNotificationAddress> <SellerAddress1> [SellerAddress2] ...");
            System.exit(1);
        }

        String name = args[0];
        String bindAddress = args[1];
        String customerNotificationAddress = args[2];
        List<String> sellerAddresses = Arrays.asList(Arrays.copyOfRange(args, 3, args.length));

        MarketplaceInstance marketplace = new MarketplaceInstance(name, bindAddress, customerNotificationAddress, sellerAddresses);
        Runtime.getRuntime().addShutdownHook(new Thread(marketplace::stop));
        marketplace.start();
    }
}