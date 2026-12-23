package org.hkust.mycquirrel;

import org.apache.flink.api.common.functions.FilterFunction;

public class OrderDateFilter
        implements FilterFunction<Order> {

    @Override
    public boolean filter(Order order) {

        return order.getOrderDate().compareTo("1993-07-01") >= 0
                && order.getOrderDate().compareTo("1993-10-01") < 0;
    }
}
