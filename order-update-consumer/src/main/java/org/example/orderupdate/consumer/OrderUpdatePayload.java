package org.example.orderupdate.consumer;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

@JsonIgnoreProperties(ignoreUnknown = true)
public record OrderUpdatePayload(
    String orderId, int seq, String event, String occurredAt) {}
