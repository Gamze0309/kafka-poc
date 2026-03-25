package org.example.orderupdate;

/**
 * ORDERS_UPDATES: must match order-update-producer.
 * PAYMENTS_REQUESTED: must match order-update-payment.
 */
public final class Topics {

  private Topics() {}

  public static final String ORDERS_UPDATES = "orders.updates";
  public static final String PAYMENTS_REQUESTED = "payments.requested";
}
