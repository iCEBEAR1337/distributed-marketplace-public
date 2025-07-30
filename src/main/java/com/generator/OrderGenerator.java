package com.generator;

import com.common.ConfigurationManager;
import com.common.MessageSerializer;
import com.common.Order;
import com.marketplace.OrderLoader;
import org.zeromq.SocketType;
import org.zeromq.ZContext;
import org.zeromq.ZMQ;

import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;

/**
 * Generator für automatische Bestellungen im Marketplace-System.
 * Erstellt in konfigurierbaren Abständen zufällige Orders und
 * sendet diese an die verfügbaren Marketplaces.
 * Nutzt PUSH-Sockets für Fire-and-Forget Nachrichtenversand.
 */
public class OrderGenerator implements AutoCloseable {
    private static final Logger LOGGER = Logger.getLogger(OrderGenerator.class.getName());
    private static final int MIN_PRODUCTS = 1;
    private static final int MAX_PRODUCTS = 3;
    private static ZMQ.Socket socket;

    private final List<String> productPool = Arrays.asList("apple", "banana", "pear", "pumpkin", "socks"); // Pool verfügbarer Produkte für zufällige Auswahl
    private static final Random random = new Random();
    private static List<String> targetAddresses = List.of(); // Liste der Marketplace-Adressen (z.B. tcp://localhost:6666)
    private final AtomicInteger orderCounter = new AtomicInteger(1); // Thread-sicherer Zähler für eindeutige Order-IDs
    private static final Map<String, ZMQ.Socket> sockets = new HashMap<>(); // Map von Adresse zu Socket für Wiederverwendung
    private static ZMQ.Context context; // ZeroMQ Context verwaltet alle Sockets
    private volatile boolean isRunning = true; // Flag für sauberes Beenden

    public OrderGenerator(List<String> targetAddresses) {
        OrderGenerator.targetAddresses = new ArrayList<>(targetAddresses);
        context = new ZContext().getContext();
        initializeSockets();
    }

    /**
     * Initialisiert PUSH-Sockets für alle Marketplace-Adressen.
     * PUSH-Sockets senden Nachrichten im Round-Robin Verfahren.
     */
    private static void initializeSockets() {
        context = ZMQ.context(1);
        for (String address : targetAddresses) {
            ZMQ.Socket socket = context.socket(ZMQ.PUSH);
            socket.connect(address);
            sockets.put(address, socket);
            System.out.println("Connected to marketplace: " + address);
        }
    }

    /**
     * Hauptschleife des Generators.
     * Erstellt und sendet Orders in konfigurierbaren Abständen.
     */
    @SuppressWarnings("BusyWait")
    public void startGenerating() {
        while (isRunning && !Thread.currentThread().isInterrupted()) {
            try {
                Order order = generateRandomOrder(); // Generiere neue zufällige Order
                sendOrder(order);

                long delay = ConfigurationManager.getNextOrderDelay();  // Wartezeit aus Konfiguration (Normalverteilung)
                Thread.sleep(delay);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt(); // Sauberes Beenden bei Interrupt
                break;
            }
        }
    }

    /**
     * Sendet eine Order an einen zufällig gewählten Marketplace
     * @param order Die zu sendende Bestellung
     */
    private static void sendOrder(Order order) {
        String target = targetAddresses.get(random.nextInt(targetAddresses.size())); // Wähle zufälligen Marketplace aus
        ZMQ.Socket socket = sockets.get(target);

        String serializedOrder = MessageSerializer.serializeOrder(order); // Serialisiere Order zu String für Übertragung
        boolean sent = socket.send(serializedOrder.getBytes(ZMQ.CHARSET));  // Sende mit DONTWAIT für nicht-blockierendes Senden

        if (sent) {
            LOGGER.info("════ NEUE ORDER ════ ID: " + order.orderId() + " → " + target + " | Produkte: " + order.productIds());
        } else {
            LOGGER.warning("Failed to send order " + order.orderId());
        }
    }

    /**
     * Generiert eine zufällige Order mit eindeutiger ID
     * Wählt 1-3 zufällige Produkte aus dem Pool
     * @return Neue Order mit zufälligen Produkten
     */
    private Order generateRandomOrder() {
        int numberOfProducts = random.nextInt(MAX_PRODUCTS - MIN_PRODUCTS + 1) + MIN_PRODUCTS; // Bestimme Anzahl der Produkte (1-3)
        Set<String> selected = new HashSet<>(); // Set verhindert Duplikate

        while (selected.size() < numberOfProducts) {
            selected.add(productPool.get(random.nextInt(productPool.size()))); // Füge zufällige Produkte hinzu, bis gewünschte Anzahl erreicht
        }
        return new Order("order-" + orderCounter.getAndIncrement(), new ArrayList<>(selected));  // Erstelle Order mit fortlaufender Nummer
    }

    /**
     * Schließt alle Ressourcen beim Beenden
     * Wird automatisch durch try-with-resources aufgerufen
     */
    @Override
    public void close() {
        isRunning = false;
        context.close(); // Schließt automatisch alle zugehörigen Sockets
    }

    /**
     * Main-Methode zum Starten des Generators
     * Erwartet Marketplace-Adressen als Kommandozeilenparameter
     * @param args Marketplace-Adressen (z.B. tcp://localhost:6666 tcp://localhost:6667)
     */
    public static void main(String[] args) {
        initializeSockets();

        if (args.length > 1 && args[0].equals("--testdata")) {
            List<String> targets = Arrays.asList(Arrays.copyOfRange(args, 1, args.length));
            OrderGenerator.targetAddresses = new ArrayList<>(targets);
            initializeSockets();

            try {
                List<Order> orders = OrderLoader.loadOrders("test-orders.json");
                for (Order order : orders) {
                    System.out.println("Sending test order: " + order.orderId());
                    sendOrder(order);
                }
            } catch (Exception e) {
                System.err.println("Error loading test orders:");
                e.printStackTrace();
            }
            return;
        }

        if (args.length == 0) {
            LOGGER.severe("Usage: OrderGenerator <TargetAddress1> [TargetAddress2] ...");
            System.exit(1);
        }
        List<String> targets = Arrays.asList(args);

        try (OrderGenerator generator = new OrderGenerator(targets)) {
            generator.startGenerating();
        }
    }
}