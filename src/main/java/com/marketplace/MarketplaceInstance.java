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

    private String getRandomSellerAddress() {
        return sellerAddresses.get(random.nextInt(sellerAddresses.size()));
    }

    private ProductResponse forwardOrderToSeller(ProductRequest request, String sellerAddress) {
        try (ZContext context = new ZContext()) {
            ZMQ.Socket socket = context.createSocket(SocketType.REQ);
            socket.setSendTimeOut(TIMEOUT_MS);
            socket.setReceiveTimeOut(TIMEOUT_MS);
            socket.connect(sellerAddress);

            LOGGER.info("Verbinde mit Verkäufer auf Adresse " + sellerAddress + " für Produkt " + request.productId);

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

    private ProductResponse tryAllSellers(ProductRequest request) {
        Set<String> triedAddresses = new HashSet<>();

        for (int attempt = 0; attempt < MAX_RETRY_ATTEMPTS && triedAddresses.size() < sellerAddresses.size(); attempt++) {
            String sellerAddress = getRandomSellerAddress();
            if (triedAddresses.contains(sellerAddress)) {
                attempt--; // Dieser Versuch zählt nicht
                continue;
            }
            triedAddresses.add(sellerAddress);
            ProductResponse response = forwardOrderToSeller(request, sellerAddress);

            if (response.success) {
                return response;
            }
        }
        return new ProductResponse(request.orderId, request.productId, false, "Kein Verkäufer konnte das Produkt liefern");
    }

    public void start() {
        LOGGER.info("Marktplatz " + name + " startet - Bind-Adresse: " + bindAddress + ", Verfügbare Verkäufer: " + sellerAddresses);

        try (ZContext context = new ZContext()) {
            ZMQ.Socket socket = context.createSocket(SocketType.PULL);
            socket.bind(bindAddress);
            socket.setReceiveTimeOut(1000);

            while (isRunning && !Thread.currentThread().isInterrupted()) {
                String message = socket.recvStr();
                if (message != null) {
                    processOrder(message);
                }
            }
        }
    }

    private void processOrder(String message) {
        try {
            Order order = MessageSerializer.deserializeOrder(message);
            LOGGER.info("════ ORDER EMPFANGEN ════ " + name + " | ID: " + order.orderId() + " | Produkte: " + order.productIds());

            List<ProductResponse> successfulReservations = new ArrayList<>();
            Map<String, ProductResponse> allResponses = new HashMap<>();
            boolean allSuccessful = true;

            // Phase 1: Versuche alle Produkte zu reservieren
            for (String productId : order.productIds()) {
                ProductRequest request = new ProductRequest(order.orderId(), productId, "order");
                ProductResponse response = tryAllSellers(request);
                allResponses.put(productId, response);

                if (response.success) {
                    successfulReservations.add(response);
                    LOGGER.info("✓ Produkt " + productId + " erfolgreich reserviert");
                } else {
                    allSuccessful = false;
                    LOGGER.warning("✗ Produkt " + productId + " konnte nicht reserviert werden");
                }
            }

            // Phase 2: SAGA Entscheidung
            if (allSuccessful) {
                LOGGER.info("SAGA COMMIT - Bestellung " + order.orderId() + ": Alle " + order.productIds().size() + " Produkte erfolgreich reserviert");
            } else {
                LOGGER.warning("SAGA ROLLBACK - Bestellung " + order.orderId() + ": Storniere " + successfulReservations.size() + " erfolgreiche Reservierungen");

                for (ProductResponse successfulRes : successfulReservations) {
                    performRollback(order.orderId(), successfulRes);
                }
            }

            logOrderSummary(order, allResponses, allSuccessful);
        } catch (Exception e) {
            LOGGER.log(Level.SEVERE, "Fehler bei der Verarbeitung der Bestellung", e);
        }
    }

    private void performRollback(String orderId, ProductResponse reservationToCancel) {
        LOGGER.info("Storniere Reservierung für Produkt " + reservationToCancel.productId);

        String sellerAddress = findSellerAddressFromResponse(reservationToCancel.message);
        if (sellerAddress == null) {
            sellerAddress = getRandomSellerAddress();
        }

        ProductRequest cancelRequest = new ProductRequest(orderId, reservationToCancel.productId, "cancel");
        ProductResponse cancelResponse = forwardOrderToSeller(cancelRequest, sellerAddress);

        if (cancelResponse.success) {
            LOGGER.info("✓ Stornierung erfolgreich für Produkt " + reservationToCancel.productId);
        } else {
            LOGGER.severe("✗ FEHLER: Stornierung fehlgeschlagen für Produkt " + reservationToCancel.productId);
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
        long successCount = responses.values().stream().filter(r -> r.success).count();
        LOGGER.info("SAGA Zusammenfassung - Bestellung " + order.orderId() + ": Status=" +
                (success ? "ERFOLGREICH" : "FEHLGESCHLAGEN") + ", Produkte reserviert=" +
                successCount + "/" + responses.size());
    }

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