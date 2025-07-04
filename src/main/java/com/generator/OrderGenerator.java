package com.generator;

import com.common.MessageSerializer;
import com.common.Order;
import org.zeromq.SocketType;
import org.zeromq.ZContext;
import org.zeromq.ZMQ;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;
import java.util.logging.Logger;

public class OrderGenerator implements AutoCloseable {
    private static final Logger LOGGER = Logger.getLogger(OrderGenerator.class.getName());
    private static final int MAX_RETRY_ATTEMPTS = 3;
    private static final int RETRY_DELAY_MS = 1000;
    private static final int DEFAULT_SOCKET_TIMEOUT = 5000;
    private static final int MIN_PRODUCTS = 1;
    private static final int MAX_PRODUCTS = 3;

    private final List<String> productPool;
    private final Random random;
    private final List<String> targetAddresses;
    private final int intervalMs;
    private final AtomicInteger orderCounter;
    private final Map<String, ZMQ.Socket> sockets;
    private final ZContext context;
    private volatile boolean isRunning;

    public OrderGenerator(List<String> targetAddresses, int intervalMs) {
        if (targetAddresses == null || targetAddresses.isEmpty()) {
            throw new IllegalArgumentException("Target addresses cannot be null or empty");
        }
        if (intervalMs <= 0) {
            throw new IllegalArgumentException("Interval must be greater than 0");
        }

        this.targetAddresses = Collections.unmodifiableList(new ArrayList<>(targetAddresses));
        this.intervalMs = intervalMs;
        this.random = new Random();
        this.orderCounter = new AtomicInteger(1);
        this.context = new ZContext(1);
        this.sockets = new ConcurrentHashMap<>();
        this.isRunning = true;
        this.productPool = Collections.unmodifiableList(Arrays.asList(
                "apple", "banana", "pear", "pumpkin", "socks"
        ));

        Runtime.getRuntime().addShutdownHook(new Thread(this::close));
        initializeSockets();
    }


    private void initializeSockets() {
        for (String addr : targetAddresses) {
            try {
                ZMQ.Socket socket = context.createSocket(SocketType.PUSH);
                if (socket == null) {
                    LOGGER.severe(() -> String.format("Failed to create socket for address: %s", addr));
                    continue;
                }

                socket.setSendTimeOut(DEFAULT_SOCKET_TIMEOUT);
                socket.setLinger(0); // Keine wartenden Nachrichten beim Schließen

                boolean connected = socket.connect(addr);
                if (!connected) {
                    LOGGER.severe(() -> String.format("Failed to connect socket to address: %s", addr));
                    socket.close();
                    continue;
                }

                sockets.put(addr, socket);
                LOGGER.info(() -> String.format("Successfully connected to marketplace: %s", addr));
            } catch (Exception e) {
                LOGGER.log(Level.SEVERE, String.format("Error initializing socket for %s", addr), e);
            }
        }

        if (sockets.isEmpty()) {
            throw new IllegalStateException("Failed to initialize any sockets");
        }
    }

    public void startGenerating() {
        if (sockets.isEmpty()) {
            LOGGER.severe("No active sockets available. Cannot start generating orders.");
            return;
        }

        while (isRunning && !Thread.currentThread().isInterrupted()) {
            try {
                if (sockets.isEmpty()) {
                    LOGGER.warning("No active sockets remaining. Stopping generator.");
                    break;
                }

                Order order = generateRandomOrder();
                if (!sendOrderWithRetry(order)) {
                    LOGGER.warning(() -> String.format("Failed to send order %s", order.getOrderId()));
                }

                Thread.sleep(Math.max(1, intervalMs));
            } catch (InterruptedException e) {
                LOGGER.info("Generator interrupted, stopping...");
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                LOGGER.log(Level.SEVERE, "Unexpected error during order generation", e);
            }
        }
    }

    private boolean sendOrderWithRetry(Order order) {
        String target = pickRandomTarget();
        if (target == null) {
            LOGGER.severe("No valid target available for sending order");
            return false;
        }

        String serializedOrder = MessageSerializer.serializeOrder(order);
        if (serializedOrder == null) {
            LOGGER.severe(() -> String.format("Failed to serialize order %s", order.getOrderId()));
            return false;
        }

        for (int attempt = 0; attempt < MAX_RETRY_ATTEMPTS; attempt++) {
            try {
                ZMQ.Socket socket = sockets.get(target);
                if (socket == null) {
                    LOGGER.warning(() -> String.format("Socket not found for target: %s", target));
                    return false;
                }

                boolean sent = socket.send(serializedOrder.getBytes(ZMQ.CHARSET), ZMQ.DONTWAIT);
                if (sent) {
                    LOGGER.info(() -> String.format("Order %s sent to %s: %s",
                            order.getOrderId(), target, order.getProductIds()));
                    return true;
                }

                int finalAttempt = attempt;
                LOGGER.warning(() -> String.format("Failed to send message on attempt %d", finalAttempt + 1));
            } catch (Exception e) {
                int finalAttempt1 = attempt;
                LOGGER.warning(() -> String.format("Send attempt %d failed: %s", finalAttempt1 + 1, e.getMessage()));
            }

            if (attempt < MAX_RETRY_ATTEMPTS - 1) {
                try {
                    Thread.sleep(RETRY_DELAY_MS);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            }
        }

        return false;
    }

    private String pickRandomTarget() {
        List<String> availableTargets = new ArrayList<>(sockets.keySet());
        return availableTargets.isEmpty() ? null :
                availableTargets.get(random.nextInt(availableTargets.size()));
    }

    private Order generateRandomOrder() {
        int numberOfProducts = random.nextInt(MAX_PRODUCTS - MIN_PRODUCTS + 1) + MIN_PRODUCTS;
        Set<String> selected = new LinkedHashSet<>();

        while (selected.size() < numberOfProducts) {
            selected.add(productPool.get(random.nextInt(productPool.size())));
        }

        return new Order("order-" + orderCounter.getAndIncrement(),
                new ArrayList<>(selected));
    }

    @Override
    public void close() {
        if (!isRunning) {
            return;
        }

        isRunning = false;
        try {
            sockets.values().forEach(socket -> {
                try {
                    if (socket != null) {
                        socket.close();
                    }
                } catch (Exception e) {
                    LOGGER.log(Level.WARNING, "Error closing socket", e);
                }
            });
            sockets.clear();

            if (context != null) {
                context.close();
            }
        } catch (Exception e) {
            LOGGER.log(Level.SEVERE, "Error during shutdown", e);
        }
    }

    public static void main(String[] args) {
        if (args.length < 2) {
            LOGGER.severe("Usage: OrderGenerator <TargetAddress1> <TargetAddress2> ... <IntervalMs>");
            System.exit(1);
        }

        try {
            int intervalMs = Integer.parseInt(args[args.length - 1]);
            List<String> targets = Arrays.asList(Arrays.copyOfRange(args, 0, args.length - 1));

            try (OrderGenerator generator = new OrderGenerator(targets, intervalMs)) {
                generator.startGenerating();
            }
        } catch (NumberFormatException e) {
            LOGGER.severe("Invalid interval value provided");
            System.exit(1);
        } catch (Exception e) {
            LOGGER.log(Level.SEVERE, "Fatal error in OrderGenerator", e);
            System.exit(1);
        }
    }
}