package org.hkust.mycquirrel;

import java.io.Serializable;

public class Order implements Serializable {

    private Integer orderKey;
    private String priority;
    private String orderDate;

    public Order() {
    }

    public Order(
            Integer orderKey,
            String priority,
            String orderDate) {

        this.orderKey = orderKey;
        this.priority = priority;
        this.orderDate = orderDate;
    }
    public Order(
            Integer orderKey,
            String priority) {

        this.orderKey = orderKey;
        this.priority = priority;
        this.orderDate = null;
    }

    public Integer getOrderKey() {
        return orderKey;
    }

    public String getPriority() {
        return priority;
    }

    public String getOrderDate() {
        return orderDate;
    }

    @Override
    public String toString() {
        return "Order{"
                + "orderKey=" + orderKey
                + ", priority='" + priority + '\''
                + ", orderDate='" + orderDate + '\''
                + '}';
    }
}
