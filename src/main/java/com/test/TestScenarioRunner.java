package com.test;

import com.common.ConfigurationManager;
import com.common.MessageSerializer;
import com.common.Order;
import org.zeromq.SocketType;
import org.zeromq.ZContext;
import org.zeromq.ZMQ;

import java.io.*;
import java.util.*;
import java.util.logging.Logger;

/**
 * Test-Runner für vordefinierte Fehlerszenarien.
 * Demonstriert alle möglichen Fehlerfälle des Systems.
 */
public class TestScenarioRunner {
    public static final Logger LOGGER = Logger.getLogger(TestScenarioRunner.class.getName());

    /**
     * Vordefinierte Test-Orders für verschiedene Szenarien
     */
    private static final List<Order> TEST_ORDERS = Arrays.asList(
            // Szenario 1: Einzelprodukt (sollte meist funktionieren)
            new Order("test-single-1", List.of("apple")),

            // Szenario 2: Mehrere Produkte (testet SAGA bei Teilerfolg)
            new Order("test-multi-1", List.of("apple", "banana", "pear")),

            // Szenario 3: Alle Produkte (hohe Fehlerwahrscheinlichkeit)
            new Order("test-all-1", List.of("apple", "banana", "pear", "pumpkin", "socks")),

            // Szenario 4: Duplikate (testet Bestandsmanagement)
            new Order("test-duplicate-1", List.of("apple", "apple", "apple")),

            // Szenario 5: Stress-Test
            new Order("test-stress-1", List.of("banana", "pear", "socks"))
    );

    public static void main(String[] args) throws IOException {
        if (args.length < 1) {
            System.err.println("Usage: TestScenarioRunner <scenario|all> [marketplace-addresses...]");
            System.err.println("Scenarios: single, multi, all-products, duplicate, stress, all");
            System.exit(1);
        }

        String scenario = args[0];
        List<String> marketplaces = args.length > 1 ?
                Arrays.asList(Arrays.copyOfRange(args, 1, args.length)) :
                List.of("tcp://localhost:6666", "tcp://localhost:6667");

        // Lade verschiedene Konfigurationen für Szenarien
        loadScenarioConfig(scenario);

        // Sende Test-Orders
        sendTestOrders(scenario, marketplaces);
    }

    /**
     * Lädt spezifische Konfiguration für Testszenario
     */
    private static void loadScenarioConfig(String scenario) {
        String configFile;

        switch (scenario) {
            case "single":
                configFile = "test-configs/low-error.properties";
                break;
            case "multi":
                configFile = "test-configs/medium-error.properties";
                break;
            // ... andere cases
            case "all":
                // Verwendet Standard-Config
                return;
            default:
                throw new IllegalArgumentException("Unknown scenario: " + scenario);
        }

        // Lade die Test-Config
        ConfigurationManager.loadTestConfig(configFile);
        LOGGER.info("Test-Konfiguration aktiviert: " + configFile);
    }

    /**
     * Sendet Test-Orders basierend auf Szenario
     */
    private static void sendTestOrders(String scenario, List<String> marketplaces) {
        try (ZContext context = new ZContext()) {
            // Erstelle Sockets für alle Marketplaces
            List<ZMQ.Socket> sockets = new ArrayList<>();
            for (String addr : marketplaces) {
                ZMQ.Socket socket = context.createSocket(SocketType.PUSH);
                socket.connect(addr);
                sockets.add(socket);
            }

            // Sende Orders basierend auf Szenario
            List<Order> ordersToSend = scenario.equals("all") ?
                    TEST_ORDERS : getOrdersForScenario(scenario);

            for (Order order : ordersToSend) {
                // Round-Robin über Marketplaces
                ZMQ.Socket socket = sockets.get(ordersToSend.indexOf(order) % sockets.size());
                String serialized = MessageSerializer.serializeOrder(order);
                socket.send(serialized.getBytes(ZMQ.CHARSET));

                LOGGER.info("Sent test order: " + order);
                Thread.sleep(2000); // Pause zwischen Orders
            }

            LOGGER.info("All test orders sent. Check logs for results.");
        } catch (Exception e) {
            LOGGER.severe("Error sending test orders: " + e.getMessage());
        }
    }

    private static List<Order> getOrdersForScenario(String scenario) {
        switch (scenario) {
            case "single": return List.of(TEST_ORDERS.get(0));
            case "multi": return List.of(TEST_ORDERS.get(1));
            case "all-products": return List.of(TEST_ORDERS.get(2));
            case "duplicate": return List.of(TEST_ORDERS.get(3));
            case "stress": return List.of(TEST_ORDERS.get(4));
            default: return TEST_ORDERS;
        }
    }
}