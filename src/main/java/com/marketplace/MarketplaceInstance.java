package com.marketplace;

import com.common.MessageSerializer;
import com.common.Order;
import com.common.ProductRequest;
import com.common.ProductResponse;
import org.zeromq.ZMQ;
import org.zeromq.ZContext;
import org.zeromq.SocketType;

import java.util.*;
import java.util.logging.*;

/**
 * Marketplace-Instanz im verteilten System.
 * Empfängt Orders vom Generator und koordiniert die Produktreservierungen bei verschiedenen Sellers.
 * Implementiert das SAGA-Pattern für verteilte Transaktionen:
 * - Entweder werden ALLE Produkte erfolgreich reserviert
 * - Oder es wird ein kompletter Rollback durchgeführt
 */
public class MarketplaceInstance {
    private static final Logger LOGGER = Logger.getLogger(MarketplaceInstance.class.getName());
    private static final int TIMEOUT_MS = 5000;
    private static final int MAX_RETRY_ATTEMPTS = 3;

    private final String name;
    private final String bindAddress;
    private final List<String> sellerAddresses;
    private final Random random = new Random();
    private volatile boolean isRunning = true;

    public MarketplaceInstance(String name, String bindAddress, List<String> sellerAddresses) {
        this.name = name;
        this.bindAddress = bindAddress;
        this.sellerAddresses = new ArrayList<>(sellerAddresses);
    }

    /**
     * Wählt zufällig eine Seller-Adresse aus der Liste.
     * Wird für Load-Balancing zwischen Sellers verwendet.
     *
     * @return Zufällige Seller-Adresse
     */
    private String getRandomSellerAddress() {
        return sellerAddresses.get(random.nextInt(sellerAddresses.size()));
    }

    /**
     * Sendet eine Produktanfrage an einen spezifischen Seller.
     * Verwendet REQ-REP Pattern für synchrone Kommunikation.
     * @param request Die Produktanfrage
     * @param sellerAddress Zieladresse des Sellers
     * @return Antwort des Sellers oder Fehler-Response
     */
    private ProductResponse forwardOrderToSeller(ProductRequest request, String sellerAddress) {
        try (ZContext context = new ZContext()) { // Neuer Context für jeden Request (Thread-Sicherheit)
            ZMQ.Socket socket = context.createSocket(SocketType.REQ); // REQ-Socket für Request-Reply Pattern
            socket.setSendTimeOut(TIMEOUT_MS);
            socket.setReceiveTimeOut(TIMEOUT_MS);
            socket.connect(sellerAddress);

            LOGGER.info("Verbinde mit Verkäufer auf Adresse " + sellerAddress + " für Produkt " + request.productId);

            String serializedRequest = MessageSerializer.serialize(request); // Serialisiere und sende Anfrage
            socket.send(serializedRequest.getBytes(ZMQ.CHARSET));

            byte[] reply = socket.recv(); // Warte auf Antwort
            if (reply == null) { // Timeout erreicht
                return new ProductResponse(request.orderId, request.productId, false, "Timeout bei der Verkäuferanfrage");
            }

            String response = new String(reply, ZMQ.CHARSET);
            if ("ERROR".equals(response)) { // Spezielle Fehlerbehandlung für ERROR-Nachrichten
                return new ProductResponse(request.orderId, request.productId, false, "Fehler bei der Verarbeitung durch den Verkäufer");
            }
            return MessageSerializer.deserializeResponse(response); // Deserialisiere normale Antwort
        }
    }

    /**
     * Versucht eine Produktanfrage bei verschiedenen Sellers.
     * Implementiert Retry-Logik mit verschiedenen Sellers bei Fehlschlägen.
     *
     * @param request Die Produktanfrage
     * @return Erfolgreiche Response oder finale Fehlermeldung
     */
    private ProductResponse tryAllSellers(ProductRequest request) {
        Set<String> triedAddresses = new HashSet<>(); // Set verhindert mehrfache Anfragen an gleichen Seller

        for (int attempt = 0; attempt < MAX_RETRY_ATTEMPTS && triedAddresses.size() < sellerAddresses.size(); attempt++) {  // Versuche maximal MAX_RETRY_ATTEMPTS mal
            String sellerAddress = getRandomSellerAddress();
            if (triedAddresses.contains(sellerAddress)) { // Überspringe bereits versuchte Seller
                attempt--; // Dieser Versuch zählt nicht
                continue;
            }
            triedAddresses.add(sellerAddress);
            ProductResponse response = forwardOrderToSeller(request, sellerAddress);

            if (response.success()) { // Bei Erfolg sofort zurückgeben
                return response;
            }
        }
        return new ProductResponse(request.orderId, request.productId, false, "Kein Verkäufer konnte das Produkt liefern");
    }

    /**
     * Hauptschleife des Marketplace.
     * Empfängt Orders und verarbeitet sie asynchron.
     */
    public void start() {
        LOGGER.info("Marktplatz " + name + " startet - Bind-Adresse: " + bindAddress + ", Verfügbare Verkäufer: " + sellerAddresses);

        try (ZContext context = new ZContext()) {
            ZMQ.Socket socket = context.createSocket(SocketType.PULL); // PULL-Socket empfängt Orders vom Generator
            socket.bind(bindAddress);
            socket.setReceiveTimeOut(1000); // Für sauberes Beenden

            while (isRunning && !Thread.currentThread().isInterrupted()) {
                String message = socket.recvStr();
                if (message != null) {
                    processOrder(message);
                }
            }
        }
    }

    /**
     * Verarbeitet eine empfangene Order.
     * Implementiert das SAGA-Pattern für atomare Transaktionen.
     *
     * @param message Serialisierte Order-Nachricht
     */
    private void processOrder(String message) {
        try {
            Order order = MessageSerializer.deserializeOrder(message); // Deserialisiere empfangene Order
            LOGGER.info("════ ORDER EMPFANGEN ════ " + name + " | ID: " + order.orderId() + " | Produkte: " + order.productIds());

            List<ProductResponse> successfulReservations = new ArrayList<>(); // Listen für SAGA-Verwaltung
            Map<String, ProductResponse> allResponses = new HashMap<>();
            boolean allSuccessful = true;

            // Phase 1: Versuche alle Produkte zu reservieren
            for (String productId : order.productIds()) {
                ProductRequest request = new ProductRequest(order.orderId(), productId, "order");
                ProductResponse response = tryAllSellers(request);
                allResponses.put(productId, response);

                if (response.success()) {
                    successfulReservations.add(response);
                    LOGGER.info("✓ Produkt " + productId + " erfolgreich reserviert");
                } else {
                    allSuccessful = false;
                    LOGGER.warning("✗ Produkt " + productId + " konnte nicht reserviert werden");
                }
            }

            // Phase 2: SAGA Entscheidung - Commit oder Rollback
            if (allSuccessful) { // Alle Produkte verfügbar - Transaktion erfolgreich
                LOGGER.info("SAGA COMMIT - Bestellung " + order.orderId() + ": Alle " + order.productIds().size() + " Produkte erfolgreich reserviert");
            } else { // Mindestens ein Produkt fehlt - Rollback aller Reservierungen
                LOGGER.warning("SAGA ROLLBACK - Bestellung " + order.orderId() + ": Storniere " + successfulReservations.size() + " erfolgreiche Reservierungen");

                for (ProductResponse successfulRes : successfulReservations) {
                    performRollback(order.orderId(), successfulRes); // Compensating Transaction: Storniere alle erfolgreichen Reservierungen
                }
            }
            logOrderSummary(order, allResponses, allSuccessful); // Finale Zusammenfassung loggen
        } catch (Exception e) {
            LOGGER.log(Level.SEVERE, "Fehler bei der Verarbeitung der Bestellung", e);
        }
    }

    /**
     * Führt Rollback einer erfolgreichen Reservierung durch.
     * Teil des SAGA-Patterns für Compensating Transactions.
     *
     * @param orderId ID der Bestellung
     * @param reservationToCancel Zu stornierende Reservierung
     */
    private void performRollback(String orderId, ProductResponse reservationToCancel) {
        LOGGER.info("Storniere Reservierung für Produkt " + reservationToCancel.productId());

        String sellerAddress = findSellerAddressFromResponse(reservationToCancel.message()); // Versuche Seller aus der Response-Nachricht zu extrahieren
        if (sellerAddress == null) {
            sellerAddress = getRandomSellerAddress();
        }

        ProductRequest cancelRequest = new ProductRequest(orderId, reservationToCancel.productId(), "cancel"); // Sende Stornierungsanfrage
        ProductResponse cancelResponse = forwardOrderToSeller(cancelRequest, sellerAddress);

        if (cancelResponse.success()) {
            LOGGER.info("✓ Stornierung erfolgreich für Produkt " + reservationToCancel.productId());
        } else {
            LOGGER.severe("✗ FEHLER: Stornierung fehlgeschlagen für Produkt " + reservationToCancel.productId());
        }
    }

    /**
     * Extrahiert Seller-Adresse aus der Response-Nachricht.
     * Nutzt das Format "Produkt reserviert von SellerX".
     * @param responseMessage Nachricht vom Seller
     * @return Seller-Adresse oder null
     */
    private String findSellerAddressFromResponse(String responseMessage) {
        if (responseMessage != null && responseMessage.contains("Seller")) {
            try {
                String sellerPart = responseMessage.substring(responseMessage.lastIndexOf("Seller")); // Extrahiere "Sellerx" aus der Nachricht
                int sellerNum = Character.getNumericValue(sellerPart.charAt(6)); // Extrahiere Nummer (X) aus "SellerX"
                int port = 5554 + sellerNum; // Berechne Port (Seller1=5555, Seller2=5556, etc.)
                return "tcp://localhost:" + port;
            } catch (Exception e) {
                return null;
            }
        }
        return null;
    }

    /**
     * Loggt eine Zusammenfassung der Order-Verarbeitung.
     * @param order Verarbeitete Order
     * @param responses Alle Produkt-Responses
     * @param success Ob die Transaktion erfolgreich war
     */
    private void logOrderSummary(Order order, Map<String, ProductResponse> responses, boolean success) {
        long successCount = responses.values().stream().filter(ProductResponse::success).count(); // Zähle erfolgreiche Reservierungen
        LOGGER.info("SAGA Zusammenfassung - Bestellung " + order.orderId() + ": Status=" +
                (success ? "ERFOLGREICH" : "FEHLGESCHLAGEN") + ", Produkte reserviert=" +
                successCount + "/" + responses.size());
    }

    /**
     * Stoppt den Marketplace sauber.
     */
    public void stop() {
        isRunning = false;
    }

    public static void main(String[] args) {
        if (args.length < 3) {
            System.err.println("Usage: MarketplaceInstance <Name> <BindAddress> <SellerAddress1> [SellerAddress2] ...");
            System.exit(1);
        }

        String name = args[0];
        String bindAddress = args[1];
        List<String> sellerAddresses = Arrays.asList(Arrays.copyOfRange(args, 2, args.length));

        MarketplaceInstance marketplace = new MarketplaceInstance(name, bindAddress, sellerAddresses);
        Runtime.getRuntime().addShutdownHook(new Thread(marketplace::stop));
        marketplace.start();
    }
}