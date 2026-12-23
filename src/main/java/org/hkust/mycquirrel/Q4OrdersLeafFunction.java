package org.hkust.mycquirrel;

import java.util.Objects;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/** Q4 leaf relation. Identity upserts are normalized to old removal/new insertion.
 * Keeps raw Orders so identity deletes can recover the old filtered tuple.
 * Independently implemented from the published Cquirrel Q4 plan; no upstream code copied.
 */
public class Q4OrdersLeafFunction extends KeyedProcessFunction<Integer,Update<Order>,Q4OrderStatus> {
    private transient ValueState<Order> orders;
    private final OrderDateFilter dateFilter=new OrderDateFilter();
    @Override public void open(Configuration configuration) throws Exception {
        orders=getRuntimeContext().getState(new ValueStateDescriptor<>("reference-orders",Order.class));
        getRuntimeContext().getLongCounter("reference-leaf-subtasks").add(1);
    }
    private boolean valid(Order order) { return order!=null && dateFilter.filter(order); }
    private boolean same(Order a,Order b) {
        return a!=null && b!=null && Objects.equals(a.getPriority(),b.getPriority())
                && Objects.equals(a.getOrderDate(),b.getOrderDate());
    }
    @Override public void processElement(Update<Order> event,Context context,Collector<Q4OrderStatus> out)
            throws Exception {
        getRuntimeContext().getLongCounter("reference-order-updates").add(1);
        Order previous=orders.value();
        Order next;
        if(event.getOperation()==Update.Operation.INSERT) next=event.getData();
        else if(event.getOperation()==Update.Operation.DELETE) next=null;
        else throw new IllegalArgumentException("Missing order operation");
        if(same(previous,next)) return; // Exact repeated current tuple, set semantics.
        if(valid(previous)) {
            out.collect(new Q4OrderStatus(Q4OrderStatus.Status.SET_ON_HOLD,previous));
            getRuntimeContext().getLongCounter("reference-set-on-hold").add(1);
        }
        if(next==null) orders.clear(); else orders.update(next);
        if(valid(next)) {
            out.collect(new Q4OrderStatus(Q4OrderStatus.Status.SET_ALIVE,next));
            getRuntimeContext().getLongCounter("reference-set-alive").add(1);
        }
    }
}
