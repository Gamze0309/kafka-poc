package org.example.orderupdate;

/** Topic name; keep identical in order-update-consumer (inventory reads this stream). */
public final class Topics {

  private Topics() {}

  public static final String ORDERS_UPDATES = "orders.updates";
}
