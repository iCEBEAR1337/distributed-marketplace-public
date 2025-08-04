package com.generator;

import com.common.*;
import org.zeromq.SocketType;
import org.zeromq.ZContext;
import org.zeromq.ZMQ;

import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;

/**
 * Generator für automatische Bestellungen mit Produktmengen
 */
public class OrderGenerator implements AutoCloseable {
    private static final Logger LOGGER = Logger.getLogger(OrderGenerator.class.getName());
    private static final int MIN_PRODUCTS = 1;
    private static final int MAX_PRODUCTS = 3;
    private static final int MAX_QUANTITY = 3; // Maximale Menge pro Produkt

    private final List<String> productPool = Arrays.asList("apple", "banana", "pear", "pumpkin", "socks");
    private static final Random random = new Random();
    private static List<String> targetAddresses = null;
    private final String notificationBindAddress;
    private final AtomicInteger orderCounter = new AtomicInteger(1);
    private static final Map<String, ZMQ.Socket> sockets = new HashMap<>();
    private final ZContext context;
    private volatile boolean isRunning = true;
    private ZMQ.Socket notificationSocket;

    public OrderGenerator(List<String> targetAddresses, String notificationBindAddress) {
        OrderGenerator.targetAddresses = new ArrayList<>(targetAddresses);
        this.notificationBindAddress = notificationBindAddress;
        this.context = new ZContext();
        initializeSockets();
        setupNotificationSocket();
    }

    /**
     * Initialisiert PUSH-Sockets für alle Marketplace-Adressen
     */
    private void initializeSockets() {
        for (String addr : targetAddresses) {
            ZMQ.Socket socket = context.createSocket(SocketType.PUSH);
            socket.setSendTimeOut(5000);
            socket.connect(addr);
            sockets.put(addr, socket);
            LOGGER.info("Connected to marketplace: " + addr);
        }
    }

    /**
     * Initialisiert Socket für den Empfang von Marketplace-Benachrichtigungen
     */
    private void setupNotificationSocket() {
        notificationSocket = context.createSocket(SocketType.PULL);
        notificationSocket.bind(notificationBindAddress);
        notificationSocket.setReceiveTimeOut(100);
        LOGGER.info("Customer notification socket bound to: " + notificationBindAddress);
    }

    /**
     * Hauptschleife des Generators
     */
    @SuppressWarnings("BusyWait")
    public void startGenerating() {
        Thread notificationThread = new Thread(this::listenForNotifications, "NotificationListener");
        notificationThread.start();

        while (isRunning && !Thread.currentThread().isInterrupted()) {
            try {
                Order order = generateRandomOrder();
                sendOrder(order);

                long delay = ConfigurationManager.getNextOrderDelay();
                Thread.sleep(delay);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }

        try {
            notificationThread.interrupt();
            notificationThread.join(1000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Hört kontinuierlich auf Benachrichtigungen vom Marketplace
     */
    private void listenForNotifications() {
        LOGGER.info("Customer notification listener gestartet");

        while (isRunning && !Thread.currentThread().isInterrupted()) {
            try {
                String message = notificationSocket.recvStr();
                if (message != null) {
                    processNotification(message);
                }
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                LOGGER.warning("Fehler beim Empfangen von Benachrichtigungen: " + e.getMessage());
            }
        }

        LOGGER.info("Customer notification listener beendet");
    }

    /**
     * Verarbeitet eine empfangene Benachrichtigung vom Marketplace
     */
    private void processNotification(String message) {
        try {
            OrderResult result = MessageSerializer.deserializeOrderResult(message);
            logCustomerNotification(result);
        } catch (Exception e) {
            LOGGER.warning("Fehler beim Verarbeiten der Marketplace-Benachrichtigung: " + e.getMessage());
        }
    }

    /**
     * Loggt die Customer-Benachrichtigung mit Mengen-Information
     */
    private void logCustomerNotification(OrderResult result) {
        StringBuilder logMessage = new StringBuilder();
        logMessage.append("\n═══════════════════════════════════════\n");

        if (result.success()) {
            String produktText = result.successfulProducts().size() == 1 ? "Produkt" : "Produkte";
            logMessage.append(String.join(", ", result.successfulProducts()))
                    .append(" wurde").append(result.successfulProducts().size() == 1 ? "" : "n")
                    .append(" bestellt und wird geliefert\n")
                    .append("   Order-ID: ").append(result.orderId());
        } else {
            if (!result.failedProducts().isEmpty()) {
                String produktText = result.failedProducts().size() == 1 ? "Produkt" : "Produkte";
                String istSind = result.failedProducts().size() == 1 ? "ist" : "sind";
                logMessage.append("❌ ").append(produktText).append(" ")
                        .append(String.join(", ", result.failedProducts()))
                        .append(" ").append(istSind).append(" derzeit nicht verfügbar\n")
                        .append("   Die Bestellung wurde vom Händler storniert\n")
                        .append("   Order-ID: ").append(result.orderId());
            }
        }

        logMessage.append("\n═══════════════════════════════════════");

        if (result.success()) {
            LOGGER.info(logMessage.toString());
        } else {
            LOGGER.warning(logMessage.toString());
        }
    }

    /**
     * Sendet eine Order an einen zufällig gewählten Marketplace
     */
    private static void sendOrder(Order order) {
        String target = targetAddresses.get(random.nextInt(targetAddresses.size()));
        ZMQ.Socket socket = sockets.get(target);

        String serializedOrder = MessageSerializer.serializeOrder(order);
        boolean sent = socket.send(serializedOrder.getBytes(ZMQ.CHARSET));

        StringBuilder logMessage = new StringBuilder();
        logMessage.append("\n═══════════════════════════════════════\n");

        if (sent) {
            logMessage.append("NEUE ORDER VERSENDET\n")
                    .append("   Order-ID: ").append(order.orderId()).append("\n")
                    .append("   Ziel: ").append(target).append("\n")
                    .append("   Produkte: ").append(order.getFormattedProducts()).append("\n")
                    .append("   Gesamt Items: ").append(order.getTotalItems());
        } else {
            logMessage.append("❌ FEHLER beim Senden von Order ").append(order.orderId());
        }

        logMessage.append("\n═══════════════════════════════════════");

        if (sent) {
            LOGGER.info(logMessage.toString());
        } else {
            LOGGER.warning(logMessage.toString());
        }
    }

    /**
     * Generiert eine zufällige Order mit Produktmengen
     * Jedes Produkt bekommt eine zufällige Menge zwischen 1 und MAX_QUANTITY
     */
    private Order generateRandomOrder() {
        int numberOfProducts = Math.max(MIN_PRODUCTS, Math.min(MAX_PRODUCTS, (int) Math.round(random.nextGaussian() * 0.7 + 2.0))); // 1-3 Produkte, Mittelwert ~2
        Set<String> selectedProducts = new HashSet<>();

        // Wähle zufällige Produkte aus
        while (selectedProducts.size() < numberOfProducts) {
            selectedProducts.add(productPool.get(random.nextInt(productPool.size())));
        }

        // Erstelle Map mit Produkten und zufälligen Mengen
        Map<String, Integer> productQuantities = new HashMap<>();
        for (String product : selectedProducts) {
            int quantity = Math.max(1, Math.min(MAX_QUANTITY, (int) Math.round(random.nextGaussian() * 0.8 + 2.0))); // 1-3 Stück, Mittelwert ~2
            productQuantities.put(product, quantity);
        }

        return new Order("order-" + orderCounter.getAndIncrement(), productQuantities);
    }

    @Override
    public void close() {
        isRunning = false;
        context.close();
    }

    public static void main(String[] args) {
        if (args.length < 2) {
            LOGGER.severe("Usage: OrderGenerator <NotificationBindAddress> <TargetAddress1> [TargetAddress2] ...");
            LOGGER.severe("Example: OrderGenerator tcp://*:7777 tcp://localhost:6666 tcp://localhost:6667");
            System.exit(1);
        }

        String notificationBindAddress = args[0];
        List<String> targets = Arrays.asList(Arrays.copyOfRange(args, 1, args.length));

        try (OrderGenerator generator = new OrderGenerator(targets, notificationBindAddress)) {
            generator.startGenerating();
        }
    }
}