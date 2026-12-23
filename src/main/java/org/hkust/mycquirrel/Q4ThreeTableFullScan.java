package org.hkust.mycquirrel;
import java.io.Serializable;
import java.util.*;
import org.apache.flink.api.common.state.*;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.hkust.mycquirrel.Q4ThreeTablePipeline.*;
public class Q4ThreeTableFullScan extends KeyedProcessFunction<Integer,Q4ThreeTableFullScan.Event,String>{
    public static class Event implements Serializable{
        public Update<Customer> c; public Update<CustomerOrder> o; public Update<Lineitem> l;
        public Event(){}
        static Event c(Update<Customer> e){Event x=new Event();x.c=e;return x;}
        static Event o(Update<CustomerOrder> e){Event x=new Event();x.o=e;return x;}
        static Event l(Update<Lineitem> e){Event x=new Event();x.l=e;return x;}
    }
    private transient MapState<Integer,Customer> customers;
    private transient MapState<Integer,CustomerOrder> orders;
    private transient MapState<String,Lineitem> lines;
    private transient MapState<String,Integer> previous;
    private transient Set<String> ends;
    private int phase;
    @Override public void open(Configuration c)throws Exception{
        customers=getRuntimeContext().getMapState(new MapStateDescriptor<>("scan-customers",Integer.class,Customer.class));
        orders=getRuntimeContext().getMapState(new MapStateDescriptor<>("scan-orders",Integer.class,CustomerOrder.class));
        lines=getRuntimeContext().getMapState(new MapStateDescriptor<>("scan-lines",String.class,Lineitem.class));
        previous=getRuntimeContext().getMapState(new MapStateDescriptor<>("scan-result",String.class,Integer.class));
        ends=new HashSet<>();
    }
    private void scan(Collector<String> out)throws Exception{
        Set<Integer> eligible=new HashSet<>(),qualified=new HashSet<>();
        for(Customer c:customers.values())if("BUILDING".equals(c.segment))eligible.add(c.key);
        for(Lineitem l:lines.values())if(l.getCommitDate().compareTo(l.getReceiptDate())<0)qualified.add(l.getOrderKey());
        Map<String,Integer> result=new TreeMap<>();
        for(CustomerOrder co:orders.values()){
            Order o=co.order;
            if(eligible.contains(co.customerKey)&&qualified.contains(o.getOrderKey())&&
                    o.getOrderDate().compareTo("1993-07-01")>=0&&o.getOrderDate().compareTo("1993-10-01")<0)
                result.put(o.getPriority(),result.getOrDefault(o.getPriority(),0)+1);
        }
        for(String group:Q4ReferenceExperiment.GROUPS){
            int count=result.getOrDefault(group,0);
            if(!Objects.equals(previous.get(group),count))out.collect(group+" -> "+count);
            previous.put(group,count);
        }
        getRuntimeContext().getLongCounter("full-scans").add(1);
    }
    @Override public void processElement(Event e,Context ctx,Collector<String> out)throws Exception{
        String relation;int marker=-1;
        if(e.c!=null){
            relation="C";Customer c=e.c.getData();
            if(c.key<0)marker=Integer.parseInt(c.segment);
            else if(e.c.getOperation()==Update.Operation.INSERT)customers.put(c.key,c);else customers.remove(c.key);
        }else if(e.o!=null){
            relation="O";CustomerOrder o=e.o.getData();int key=o.order.getOrderKey();
            if(key<0)marker=Integer.parseInt(o.order.getOrderDate());
            else if(e.o.getOperation()==Update.Operation.INSERT)orders.put(key,o);else orders.remove(key);
        }else{
            relation="L";Lineitem l=e.l.getData();String key=l.getOrderKey()+":"+l.getLineNumber();
            if(l.getOrderKey()<0)marker=l.getLineNumber();
            else if(e.l.getOperation()==Update.Operation.INSERT)lines.put(key,l);else lines.remove(key);
        }
        if(marker>=0){
            if(marker!=phase||!ends.add(relation))throw new AssertionError("Scan barrier mismatch");
            if(ends.size()==3){
                if(phase==0)scan(out);
                for(String group:Q4ReferenceExperiment.GROUPS)out.collect("@B\t"+phase+"\t0\t"+group);
                phase++;ends.clear();
            }
        }else{
            getRuntimeContext().getLongCounter("scan-input-"+phase).add(1);
            if(phase>0)scan(out);
        }
    }
}
