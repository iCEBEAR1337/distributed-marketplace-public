package com.generator;

import com.common.ConfigurationManager;
import com.common.MessageSerializer;
import com.common.Order;
import org.zeromq.SocketType;
import org.zeromq.ZContext;
import org.zeromq.ZMQ;

import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;

public class OrderGenerator implements AutoCloseable {
    private static final Logger LOGGER = Logger.getLogger(OrderGenerator.class.getName());
    private static final int MIN_PRODUCTS = 1;
    private static final int MAX_PRODUCTS = 3;

    private final List<String> productPool = Arrays.asList("apple", "banana", "pear", "pumpkin", "socks");
    private final Random random = new Random();
    private final List<String> targetAddresses;
    private final AtomicInteger orderCounter = new AtomicInteger(1);
    private final Map<String, ZMQ.Socket> sockets = new HashMap<>();
    private final ZContext context;
    private volatile boolean isRunning = true;

    public OrderGenerator(List<String> targetAddresses) {
        this.targetAddresses = new ArrayList<>(targetAddresses);
        this.context = new ZContext();
        initializeSockets();
    }

    private void initializeSockets() {
        for (String addr : targetAddresses) {
            ZMQ.Socket socket = context.createSocket(SocketType.PUSH);
            socket.setSendTimeOut(5000);
            socket.connect(addr);
            sockets.put(addr, socket);
            LOGGER.info("Connected to marketplace: " + addr);
        }
    }

    @SuppressWarnings("BusyWait")
    public void startGenerating() {
        while (isRunning && !Thread.currentThread().isInterrupted()) {
            try {
                Order order = generateRandomOrder();
                sendOrder(order);

                // Nutze ConfigurationManager für Delay!
                long delay = ConfigurationManager.getNextOrderDelay();
                Thread.sleep(delay);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    private void sendOrder(Order order) {
        String target = targetAddresses.get(random.nextInt(targetAddresses.size()));
        ZMQ.Socket socket = sockets.get(target);

        String serializedOrder = MessageSerializer.serializeOrder(order);
        boolean sent = socket.send(serializedOrder.getBytes(ZMQ.CHARSET));

        if (sent) {
            LOGGER.info("════ NEUE ORDER ════ ID: " + order.orderId() + " → " + target + " | Produkte: " + order.productIds());
        } else {
            LOGGER.warning("Failed to send order " + order.orderId());
        }
    }

    private Order generateRandomOrder() {
        int numberOfProducts = random.nextInt(MAX_PRODUCTS - MIN_PRODUCTS + 1) + MIN_PRODUCTS;
        Set<String> selected = new HashSet<>();

        while (selected.size() < numberOfProducts) {
            selected.add(productPool.get(random.nextInt(productPool.size())));
        }

        return new Order("order-" + orderCounter.getAndIncrement(), new ArrayList<>(selected));
    }

    @Override
    public void close() {
        isRunning = false;
        context.close(); // Schließt automatisch alle Sockets
    }

    public static void main(String[] args) {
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