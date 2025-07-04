package com.marketplace;

import com.common.MessageSerializer;
import com.common.Order;
import com.common.ProductRequest;
import com.common.ProductResponse;
import org.zeromq.ZMQ;
import org.zeromq.ZContext;
import org.zeromq.SocketType;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.logging.*;
import java.util.logging.Formatter;

public class MarketplaceInstance {
    private static final Logger LOGGER = Logger.getLogger(MarketplaceInstance.class.getName());
    private static final DateTimeFormatter TIME_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");
    private static final int TIMEOUT_MS = 5000;
    private static final int MAX_RETRY_ATTEMPTS = 3;

    private final String name;
    private final String bindAddress;
    private final List<String> sellerAddresses;
    private final Random random;
    private volatile boolean isRunning;

    static {
        Logger rootLogger = Logger.getLogger("");
        rootLogger.setLevel(Level.INFO);

        for (Handler handler : rootLogger.getHandlers()) {
            rootLogger.removeHandler(handler);
        }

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

    public MarketplaceInstance(String name, String bindAddress, List<String> sellerAddresses) {
        this.name = name;
        this.bindAddress = bindAddress;
        this.sellerAddresses = new ArrayList<>(sellerAddresses);
        this.random = new Random();
        this.isRunning = true;
    }

    private String getRandomSellerAddress() {
        if (sellerAddresses.isEmpty()) {
            throw new IllegalStateException("Keine Seller-Adressen verfügbar");
        }
        return sellerAddresses.get(random.nextInt(sellerAddresses.size()));
    }

    private ProductResponse forwardOrderToSeller(ProductRequest request, String sellerAddress) {
        try (ZContext context = new ZContext()) {
            ZMQ.Socket socket = context.createSocket(ZMQ.REQ);
            socket.setSendTimeOut(TIMEOUT_MS);
            socket.setReceiveTimeOut(TIMEOUT_MS);

            LOGGER.info(String.format("Verbinde mit Verkäufer auf Adresse %s für Produkt %s",
                    sellerAddress, request.productId));

            socket.connect(sellerAddress);

            String serializedRequest = MessageSerializer.serialize(request);
            boolean sent = socket.send(serializedRequest.getBytes(ZMQ.CHARSET));

            if (!sent) {
                return new ProductResponse(
                        request.orderId,
                        request.productId,
                        false,
                        "Konnte Anfrage nicht an Verkäufer senden"
                );
            }

            byte[] reply = socket.recv();
            if (reply == null) {
                return new ProductResponse(
                        request.orderId,
                        request.productId,
                        false,
                        "Timeout bei der Verkäuferanfrage"
                );
            }

            String response = new String(reply, ZMQ.CHARSET);
            if ("ERROR".equals(response)) {
                return new ProductResponse(
                        request.orderId,
                        request.productId,
                        false,
                        "Fehler bei der Verarbeitung durch den Verkäufer"
                );
            }

            try {
                return MessageSerializer.deserializeResponse(response);
            } catch (IllegalArgumentException e) {
                LOGGER.warning("Ungültige Antwort vom Verkäufer erhalten: " + response);
                return new ProductResponse(
                        request.orderId,
                        request.productId,
                        false,
                        "Ungültiges Antwortformat vom Verkäufer"
                );
            }
        }
    }

    private ProductResponse tryAllSellers(ProductRequest request) {
        List<String> triedAddresses = new ArrayList<>();
        ProductResponse lastResponse = null;

        for (int attempt = 0; attempt < MAX_RETRY_ATTEMPTS; attempt++) {
            String sellerAddress = getRandomSellerAddress();
            while (triedAddresses.contains(sellerAddress) && triedAddresses.size() < sellerAddresses.size()) {
                sellerAddress = getRandomSellerAddress();
            }

            if (triedAddresses.contains(sellerAddress)) {
                break; // Alle Verkäufer wurden bereits probiert
            }

            triedAddresses.add(sellerAddress);
            lastResponse = forwardOrderToSeller(request, sellerAddress);

            if (lastResponse.success) {
                return lastResponse;
            }
        }

        return lastResponse != null ? lastResponse : new ProductResponse(
                request.orderId,
                request.productId,
                false,
                "Kein Verkäufer konnte das Produkt liefern"
        );
    }

    public void start() {
        if (sellerAddresses.isEmpty()) {
            LOGGER.severe("Keine Verkäufer-Adressen konfiguriert. Marktplatz wird nicht gestartet.");
            return;
        }

        LOGGER.info(String.format("""
                ╔════════════════════════════════════════════════════
                ║ Marktplatz %s startet
                ║ Bind-Adresse: %s
                ║ Verfügbare Verkäufer: %s
                ╚════════════════════════════════════════════════════
                """,
                name, bindAddress, String.join(", ", sellerAddresses)));

        try (ZContext context = new ZContext()) {
            ZMQ.Socket socket = context.createSocket(SocketType.PULL);
            socket.bind(bindAddress);

            while (isRunning && !Thread.currentThread().isInterrupted()) {
                try {
                    String message = socket.recvStr(ZMQ.DONTWAIT);
                    if (message != null) {
                        processOrder(message);
                    }
                    Thread.sleep(100);
                } catch (Exception e) {
                    LOGGER.log(Level.SEVERE, "Fehler beim Empfangen der Nachricht", e);
                }
            }
        }
    }

    private void processOrder(String message) {
        try {
            Order order = MessageSerializer.deserializeOrder(message);
            if (order == null) {
                LOGGER.warning("Ungültige Bestellung empfangen: " + message);
                return;
            }

            LOGGER.info(String.format("""
                ╔════════════════════════════════════════════════════
                ║ Neue Bestellung eingegangen bei Marktplatz: %s
                ║ Bestellnummer: %s
                ║ Produkte: %s
                ╚════════════════════════════════════════════════════
                """, name, order.getOrderId(), String.join(", ", order.getProductIds())));

            // SAGA: Sammle alle Reservierungen für möglichen Rollback
            List<ProductResponse> successfulReservations = new ArrayList<>();
            Map<String, ProductResponse> allResponses = new HashMap<>();
            boolean allSuccessful = true;

            // Phase 1: Versuche alle Produkte zu reservieren
            for (String productId : order.getProductIds()) {
                ProductRequest request = new ProductRequest(
                        order.getOrderId(),
                        productId,
                        "order"
                );

                ProductResponse response = tryAllSellers(request);
                allResponses.put(productId, response);

                if (response.success) {
                    successfulReservations.add(response);
                    LOGGER.info(String.format("✓ Produkt %s erfolgreich reserviert", productId));
                } else {
                    allSuccessful = false;
                    LOGGER.warning(String.format("✗ Produkt %s konnte nicht reserviert werden", productId));
                }
            }

            // Phase 2: SAGA Entscheidung - Commit oder Rollback
            if (allSuccessful) {
                // Alle erfolgreich - Transaktion abschließen
                LOGGER.info(String.format("""
                    ╔════════════════════════════════════════════════════
                    ║ SAGA COMMIT - Bestellung %s
                    ║ Alle %d Produkte erfolgreich reserviert
                    ║ Transaktion wird bestätigt
                    ╚════════════════════════════════════════════════════
                    """, order.getOrderId(), order.getProductIds().size()));

            } else {
                // Mindestens ein Fehler - ROLLBACK aller erfolgreichen Reservierungen
                LOGGER.warning(String.format("""
                    ╔════════════════════════════════════════════════════
                    ║ SAGA ROLLBACK - Bestellung %s
                    ║ Nicht alle Produkte verfügbar
                    ║ Storniere %d erfolgreiche Reservierungen
                    ╚════════════════════════════════════════════════════
                    """, order.getOrderId(), successfulReservations.size()));

                // Compensating Transaction: Storniere alle erfolgreichen Reservierungen
                for (ProductResponse successfulRes : successfulReservations) {
                    performRollback(order.getOrderId(), successfulRes);
                }
            }

            // Finale Zusammenfassung
            logOrderSummary(order, allResponses, allSuccessful);

        } catch (Exception e) {
            LOGGER.log(Level.SEVERE, "Fehler bei der Verarbeitung der Bestellung", e);
        }
    }

    private void performRollback(String orderId, ProductResponse reservationToCancel) {
        LOGGER.info(String.format("Storniere Reservierung für Produkt %s...",
                reservationToCancel.productId));

        // Finde den Seller, der das Produkt reserviert hat
        String sellerInfo = reservationToCancel.message; // z.B. "Produkt reserviert von Seller1"
        String sellerAddress = findSellerAddressFromResponse(sellerInfo);

        if (sellerAddress == null) {
            // Fallback: Versuche bei allen Sellern
            LOGGER.warning("Seller-Adresse nicht ermittelbar, versuche alle Seller");
            sellerAddress = getRandomSellerAddress();
        }

        // Sende Stornierungsanfrage
        ProductRequest cancelRequest = new ProductRequest(
                orderId,
                reservationToCancel.productId,
                "cancel"  // Action = cancel für Stornierung
        );

        ProductResponse cancelResponse = forwardOrderToSeller(cancelRequest, sellerAddress);

        if (cancelResponse.success) {
            LOGGER.info(String.format("✓ Stornierung erfolgreich für Produkt %s",
                    reservationToCancel.productId));
        } else {
            LOGGER.severe(String.format("✗ FEHLER: Stornierung fehlgeschlagen für Produkt %s",
                    reservationToCancel.productId));
        }
    }

    private String findSellerAddressFromResponse(String responseMessage) {
        // Extrahiere Seller-Nummer aus "Produkt reserviert von SellerX"
        if (responseMessage != null && responseMessage.contains("Seller")) {
            try {
                String sellerPart = responseMessage.substring(responseMessage.lastIndexOf("Seller"));
                String sellerNum = sellerPart.substring(6, 7); // Extrahiere Nummer
                int port = 5554 + Integer.parseInt(sellerNum); // Seller1=5555, Seller2=5556, etc.
                return "tcp://localhost:" + port;
            } catch (Exception e) {
                LOGGER.warning("Konnte Seller-Adresse nicht extrahieren: " + e.getMessage());
            }
        }
        return null;
    }

    private void logOrderSummary(Order order, Map<String, ProductResponse> responses, boolean success) {
        String status = success ? "ERFOLGREICH (COMMITTED)" : "FEHLGESCHLAGEN (ROLLED BACK)";
        long successCount = responses.values().stream().filter(r -> r.success).count();

        LOGGER.info(String.format("""
            ╔════════════════════════════════════════════════════
            ║ SAGA Transaktions-Zusammenfassung
            ║ Bestellnummer: %s
            ║ Status: %s
            ║ Produkte reserviert: %d/%d
            ║ Ergebnis: %s
            ╚════════════════════════════════════════════════════
            """,
                order.getOrderId(),
                status,
                successCount,
                responses.size(),
                success ? "Kunde erhält ALLE Produkte" : "Kunde erhält KEINE Produkte"
        ));
    }

    public void stop() {
        isRunning = false;
        LOGGER.info(String.format("Stoppe Marktplatz %s...", name));
    }

    private static void printUsageAndExit() {
        System.err.println("Verwendung: MarketplaceInstance <Name> <BindAddress> <SellerAddress1> [SellerAddress2 ...]");
        System.err.println();
        System.err.println("Beispiel:");
        System.err.println("  java -cp . com.marketplace.MarketplaceInstance MarketA tcp://*:6666 tcp://localhost:5555 tcp://localhost:5556");
        System.err.println();
        System.err.println("Parameter:");
        System.err.println("  Name          - Name des Marktplatzes (z.B. MarketA)");
        System.err.println("  BindAddress   - Adresse zum Binden (z.B. tcp://*:6666)");
        System.err.println("  SellerAddress - Adressen der Verkäufer (z.B. tcp://localhost:5555)");
        System.err.println();
        System.err.println("Hinweis: Starten Sie zuerst die Seller-Instanzen, bevor Sie den Marketplace starten!");
        System.exit(1);
    }

    public static void main(String[] args) {
        if (args.length < 3) {
            printUsageAndExit();
        }

        String name = args[0];
        String bindAddress = args[1];
        List<String> sellerAddresses = Arrays.asList(Arrays.copyOfRange(args, 2, args.length));

        // Validierung der Eingaben
        if (name.trim().isEmpty()) {
            System.err.println("Fehler: Name darf nicht leer sein!");
            printUsageAndExit();
        }

        if (!bindAddress.startsWith("tcp://")) {
            System.err.println("Fehler: BindAddress muss mit 'tcp://' beginnen!");
            printUsageAndExit();
        }

        for (String sellerAddr : sellerAddresses) {
            if (!sellerAddr.startsWith("tcp://")) {
                System.err.println("Fehler: Alle Seller-Adressen müssen mit 'tcp://' beginnen!");
                printUsageAndExit();
            }
        }

        System.out.println("Starte Marktplatz mit folgenden Parametern:");
        System.out.println("  Name: " + name);
        System.out.println("  Bind-Adresse: " + bindAddress);
        System.out.println("  Seller-Adressen: " + String.join(", ", sellerAddresses));
        System.out.println();

        MarketplaceInstance marketplace = new MarketplaceInstance(name, bindAddress, sellerAddresses);
        Runtime.getRuntime().addShutdownHook(new Thread(marketplace::stop));
        marketplace.start();
    }
}