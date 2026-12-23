package org.hkust.mycquirrel;

import java.io.Serializable;

/** A qualifying Lineitem-Orders join tuple and its addition/removal action. */
public class Q4JoinDelta implements Serializable {
    private Update.Operation operation;
    private Order order;
    private Lineitem lineitem;
    public Q4JoinDelta() {}
    public Q4JoinDelta(Update.Operation operation, Order order, Lineitem lineitem) {
        this.operation=operation; this.order=order; this.lineitem=lineitem;
    }
    public Update.Operation getOperation() { return operation; }
    public Order getOrder() { return order; }
    public Lineitem getLineitem() { return lineitem; }
}
