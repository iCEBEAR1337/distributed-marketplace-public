package com.common;

import com.fasterxml.jackson.annotation.JsonProperty;

public class ProductRequest {
    @JsonProperty
    public String orderId;

    @JsonProperty
    public String productId;

    @JsonProperty
    public String action;

    public ProductRequest(String orderId, String productId, String action) {
        this.orderId = orderId;
        this.productId = productId;
        this.action = action;
    }

    public ProductRequest() {

    }

    @Override
    public String toString() {
        return "ProductRequest{" +
                "orderId='" + orderId + '\'' +
                ", productId='" + productId + '\'' +
                ", action='" + action + '\'' +
                '}';
    }
}
