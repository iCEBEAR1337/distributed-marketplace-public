package com.common;


public class ProductResponse {

    public final String orderId;
    public final String productId;
    public final boolean success;
    public final String message;

    public ProductResponse(String orderId, String productId, boolean success, String message) {
        this.orderId = orderId;
        this.productId = productId;
        this.success = success;
        this.message = message;
    }

    @Override
    public String toString() {
        return "ProductResponse{" +
                "orderId='" + orderId + '\'' +
                ", productId='" + productId + '\'' +
                ", success=" + success +
                ", message='" + message + '\'' +
                '}';
    }
}
