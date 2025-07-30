package com.marketplace;

import com.common.Order;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.util.ArrayList;
import java.util.List;

public class OrderLoader {

    public static List<Order> loadOrders(String filename) throws Exception {
        InputStream input = OrderLoader.class.getClassLoader().getResourceAsStream(filename);
        if (input == null) {
            throw new IllegalArgumentException("File not found: " + filename);
        }

        BufferedReader reader = new BufferedReader(new InputStreamReader(input));
        StringBuilder jsonBuilder = new StringBuilder();
        String line;
        while ((line = reader.readLine()) != null) {
            jsonBuilder.append(line.trim());
        }

        String json = jsonBuilder.toString().replaceAll("[\\[\\]{}\"]", "");

        String[] orderStrings = json.split("orderId:");

        List<Order> orders = new ArrayList<>();

        for (int i = 1; i < orderStrings.length; i++) {
            String[] parts = orderStrings[i].split("productIds:");
            String orderId = parts[0].replace(",", "").trim();
            String[] productIdParts = parts[1].split(",");
            List<String> productIds = new ArrayList<>();
            for (String p : productIdParts) {
                String cleaned = p.trim();
                if (!cleaned.isEmpty()) {
                    productIds.add(cleaned);
                }
            }
            orders.add(new Order(orderId, productIds));
        }

        return orders;
    }
}
