package org.hkust.mycquirrel;

import java.io.Serializable;

/** Status message from the Orders leaf to the Lineitem root. */
public class Q4OrderStatus implements Serializable {
    public enum Status { SET_ALIVE, SET_ON_HOLD }
    private Status status;
    private Order order;
    public Q4OrderStatus() {}
    public Q4OrderStatus(Status status, Order order) { this.status=status; this.order=order; }
    public Status getStatus() { return status; }
    public Order getOrder() { return order; }
}
