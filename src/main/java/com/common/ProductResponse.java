package com.common;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

public class ProductResponse {
    @JsonProperty
    public final String orderId;

    @JsonProperty
    public final String productId;

    @JsonProperty
    public final boolean success;

    @JsonProperty
    public final String message;

    @JsonCreator
    public ProductResponse(
            @JsonProperty("orderId") String orderId,
            @JsonProperty("productId") String productId,
            @JsonProperty("success") boolean success,
            @JsonProperty("message") String message) {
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
