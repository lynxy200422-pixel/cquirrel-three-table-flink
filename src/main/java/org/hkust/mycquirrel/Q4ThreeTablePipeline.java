package org.hkust.mycquirrel;

import java.io.Serializable;
import java.util.Objects;
import org.apache.flink.api.common.state.*;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;

/** Three-table Q4 extension, with a fixed customer foreign key per order identity. */
public final class Q4ThreeTablePipeline {
    private Q4ThreeTablePipeline() {}

    public static final class Customer implements Serializable {
        public int key;
        public String segment;
        public Customer() {}
        public Customer(int key, String segment) { this.key=key; this.segment=segment; }
    }

    public static final class CustomerOrder implements Serializable {
        public int customerKey;
        public Order order;
        public CustomerOrder() {}
        public CustomerOrder(int customerKey, Order order) {
            this.customerKey=customerKey; this.order=order;
        }
    }

    public static DataStream<String> build(DataStream<Update<Customer>> customers,
            DataStream<Update<CustomerOrder>> orders, DataStream<Update<Lineitem>> lines) {
        DataStream<Update<CustomerOrder>> routed=orders.keyBy(e->e.getData().order.getOrderKey())
                .process(new OrderRouting()).name("Three-table Q4 order routing");
        DataStream<Q4OrderStatus> status=customers.keyBy(e->e.getData().key)
                .process(new CustomerLeaf()).name("Three-table Q4 Customer leaf")
                .connect(routed).keyBy(e->e.key,e->e.getData().customerKey)
                .process(new OrdersMiddle()).name("Three-table Q4 Orders middle");
        return status.connect(lines).keyBy(e->e.getOrder().getOrderKey(),e->e.getData().getOrderKey())
                .process(new Q4LineitemRootFunction()).name("Three-table Q4 Lineitem root")
                .keyBy(e->e.getOrder().getPriority()).process(new Q4CountDistinctFunction())
                .name("Three-table Q4 COUNT DISTINCT");
    }

    public static final class CustomerStatus implements Serializable {
        public int key;
        public boolean alive;
        public int phase;
        public CustomerStatus() {}
        public CustomerStatus(int key, boolean alive) { this.key=key; this.alive=alive; }
    }

    static class OrderRouting extends KeyedProcessFunction<Integer,Update<CustomerOrder>,Update<CustomerOrder>> {
        private transient ValueState<Integer> owner;
        @Override public void open(Configuration c) throws Exception {
            owner=getRuntimeContext().getState(new ValueStateDescriptor<>("order-owner",Integer.class));
        }
        @Override public void processElement(Update<CustomerOrder> e,Context c,Collector<Update<CustomerOrder>> out)
                throws Exception {
            CustomerOrder row=e.getData();
            Integer known=owner.value();
            if(e.getOperation()==Update.Operation.INSERT) {
                if(known!=null && known!=row.customerKey)
                    throw new IllegalArgumentException("Order customer foreign key changed: "+c.getCurrentKey());
                if(known==null) owner.update(row.customerKey);
                out.collect(e);
            } else if(e.getOperation()==Update.Operation.DELETE) {
                if(known!=null) out.collect(new Update<>(e.getOperation(),new CustomerOrder(known,row.order)));
            } else throw new IllegalArgumentException("Missing order operation");
        }
    }

    static class CustomerLeaf extends KeyedProcessFunction<Integer,Update<Customer>,CustomerStatus> {
        private transient ValueState<Boolean> eligible;
        @Override public void open(Configuration c) throws Exception {
            eligible=getRuntimeContext().getState(new ValueStateDescriptor<>("customer-eligible",Boolean.class));
        }
        @Override public void processElement(Update<Customer> e,Context c,Collector<CustomerStatus> out)
                throws Exception {
            if(e.getOperation()==null) throw new IllegalArgumentException("Missing customer operation");
            boolean before=Boolean.TRUE.equals(eligible.value());
            boolean after=e.getOperation()==Update.Operation.INSERT && "BUILDING".equals(e.getData().segment);
            if(before==after) return;
            if(after) eligible.update(true); else eligible.clear();
            out.collect(new CustomerStatus(c.getCurrentKey(),after));
        }
    }

    static class OrdersMiddle extends KeyedCoProcessFunction<Integer,CustomerStatus,Update<CustomerOrder>,Q4OrderStatus> {
        private transient ValueState<Boolean> child;
        private transient MapState<Integer,Order> dated;
        private final OrderDateFilter dates=new OrderDateFilter();
        @Override public void open(Configuration c) throws Exception {
            child=getRuntimeContext().getState(new ValueStateDescriptor<>("customer-child",Boolean.class));
            dated=getRuntimeContext().getMapState(new MapStateDescriptor<>("date-qualified-orders",Integer.class,Order.class));
        }
        private void emit(Collector<Q4OrderStatus> out,Order order,boolean alive) {
            out.collect(new Q4OrderStatus(alive?Q4OrderStatus.Status.SET_ALIVE:Q4OrderStatus.Status.SET_ON_HOLD,order));
        }
        @Override public void processElement1(CustomerStatus e,Context c,Collector<Q4OrderStatus> out) throws Exception {
            if(Boolean.TRUE.equals(child.value())==e.alive) return;
            if(e.alive) child.update(true); else child.clear();
            for(Order order:dated.values()) emit(out,order,e.alive);
        }
        @Override public void processElement2(Update<CustomerOrder> e,Context c,Collector<Q4OrderStatus> out)
                throws Exception {
            Order row=e.getData().order;
            int key=row.getOrderKey();
            Order before=dated.get(key);
            Order after=e.getOperation()==Update.Operation.INSERT && dates.filter(row)?row:null;
            if(before!=null && after!=null && Objects.equals(before.getPriority(),after.getPriority())
                    && Objects.equals(before.getOrderDate(),after.getOrderDate())) return;
            boolean live=Boolean.TRUE.equals(child.value());
            if(before!=null && live) emit(out,before,false);
            if(after==null) dated.remove(key); else dated.put(key,after);
            if(after!=null && live) emit(out,after,true);
        }
    }
}
