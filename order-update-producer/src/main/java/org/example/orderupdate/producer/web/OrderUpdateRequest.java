package org.example.orderupdate.producer.web;

/** JSON body for POST /api/orders/{orderId}/updates. */
public record OrderUpdateRequest(int seq, String event) {}
