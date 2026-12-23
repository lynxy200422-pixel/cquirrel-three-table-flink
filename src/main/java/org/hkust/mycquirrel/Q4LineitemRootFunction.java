package org.hkust.mycquirrel;

import java.util.Objects;
import org.apache.flink.api.common.state.*;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;

/** Foreign-key root Lineitem -> Orders, with one child relation.
 * Index contains filtered Lineitems, including tuples waiting for their Order.
 * Each stored tuple is live exactly when satisfiedChildren==1.
 */
public class Q4LineitemRootFunction extends KeyedCoProcessFunction<
        Integer,Q4OrderStatus,Update<Lineitem>,Q4JoinDelta> {
    private transient ValueState<Order> child;
    private transient ValueState<Integer> satisfiedChildren;
    private transient MapState<Integer,Lineitem> tuples;
    @Override public void open(Configuration configuration) throws Exception {
        child=getRuntimeContext().getState(new ValueStateDescriptor<>("reference-child-order",Order.class));
        satisfiedChildren=getRuntimeContext().getState(new ValueStateDescriptor<>("reference-child-count",Integer.class));
        tuples=getRuntimeContext().getMapState(new MapStateDescriptor<>("reference-line-index",Integer.class,Lineitem.class));
        getRuntimeContext().getLongCounter("reference-root-subtasks").add(1);
    }
    private boolean valid(Lineitem item) {
        return item!=null && item.getCommitDate().compareTo(item.getReceiptDate())<0;
    }
    private boolean same(Lineitem a,Lineitem b) {
        return a!=null && b!=null && Objects.equals(a.getCommitDate(),b.getCommitDate())
                && Objects.equals(a.getReceiptDate(),b.getReceiptDate());
    }
    private void emit(Update.Operation op,Order order,Lineitem item,Collector<Q4JoinDelta> out) {
        out.collect(new Q4JoinDelta(op,order,item));
        getRuntimeContext().getLongCounter(op==Update.Operation.INSERT
                ? "reference-join-additions" : "reference-join-removals").add(1);
    }
    @Override public void processElement1(Q4OrderStatus event,Context context,Collector<Q4JoinDelta> out)
            throws Exception {
        Integer stored=satisfiedChildren.value(); int count=stored==null?0:stored;
        getRuntimeContext().getLongCounter("reference-status-updates").add(1);
        if(event.getStatus()==Q4OrderStatus.Status.SET_ALIVE) {
            if(count!=0 || child.value()!=null) throw new IllegalStateException("Duplicate alive child");
            child.update(event.getOrder()); satisfiedChildren.update(1);
            for(Lineitem item:tuples.values()) {
                getRuntimeContext().getLongCounter("reference-root-status-visits").add(1);
                emit(Update.Operation.INSERT,event.getOrder(),item,out);
            }
        } else if(event.getStatus()==Q4OrderStatus.Status.SET_ON_HOLD) {
            Order previous=child.value();
            if(count!=1 || previous==null || !Objects.equals(previous.getPriority(),event.getOrder().getPriority())
                    || !Objects.equals(previous.getOrderDate(),event.getOrder().getOrderDate()))
                throw new IllegalStateException("Child withdrawal does not match stored tuple");
            for(Lineitem item:tuples.values()) {
                getRuntimeContext().getLongCounter("reference-root-status-visits").add(1);
                emit(Update.Operation.DELETE,previous,item,out);
            }
            child.clear(); satisfiedChildren.clear(); // Retain waiting Lineitems, no cascade.
        } else throw new IllegalArgumentException("Missing child status");
    }
    @Override public void processElement2(Update<Lineitem> event,Context context,Collector<Q4JoinDelta> out)
            throws Exception {
        getRuntimeContext().getLongCounter("reference-line-updates").add(1);
        Lineitem incoming=event.getData(); int identity=incoming.getLineNumber();
        Lineitem previous=tuples.get(identity);
        Lineitem next;
        if(event.getOperation()==Update.Operation.INSERT) next=valid(incoming)?incoming:null;
        else if(event.getOperation()==Update.Operation.DELETE) next=null;
        else throw new IllegalArgumentException("Missing lineitem operation");
        if(same(previous,next)) return;
        Order order=child.value();
        if(previous!=null && order!=null) emit(Update.Operation.DELETE,order,previous,out);
        if(next==null) tuples.remove(identity); else tuples.put(identity,next);
        if(next!=null && order!=null) emit(Update.Operation.INSERT,order,next,out);
    }
}
