package org.hkust.mycquirrel;

import org.apache.flink.api.common.state.*;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/** Per-priority reference counts for COUNT DISTINCT(orderKey) over join deltas. */
public class Q4CountDistinctFunction extends KeyedProcessFunction<String,Q4JoinDelta,String> {
    private transient MapState<Integer,Integer> references;
    private transient ValueState<Integer> total;
    @Override public void open(Configuration configuration) throws Exception {
        references=getRuntimeContext().getMapState(new MapStateDescriptor<>("reference-distinct-map",Integer.class,Integer.class));
        total=getRuntimeContext().getState(new ValueStateDescriptor<>("reference-distinct-total",Integer.class));
        getRuntimeContext().getLongCounter("reference-distinct-subtasks").add(1);
    }
    @Override public void processElement(Q4JoinDelta event,Context context,Collector<String> out) throws Exception {
        int key=event.getOrder().getOrderKey();
        Integer stored=references.get(key), storedTotal=total.value();
        int previous=stored==null?0:stored, count=storedTotal==null?0:storedTotal;
        if(event.getOperation()==Update.Operation.INSERT) {
            references.put(key,previous+1); if(previous==0) count++;
        } else if(event.getOperation()==Update.Operation.DELETE) {
            if(previous<=0) throw new IllegalStateException("Removing absent join reference");
            if(previous==1) { references.remove(key); count--; }
            else references.put(key,previous-1);
        } else throw new IllegalArgumentException("Missing join delta operation");
        if(count<0) throw new IllegalStateException("Negative distinct count");
        if(count==0) total.clear(); else total.update(count);
        out.collect(event.getOrder().getPriority()+" -> "+count);
        getRuntimeContext().getLongCounter("reference-distinct-inputs").add(1);
    }
}
