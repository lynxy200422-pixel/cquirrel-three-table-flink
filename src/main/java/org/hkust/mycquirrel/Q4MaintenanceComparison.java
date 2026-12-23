package org.hkust.mycquirrel;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.common.accumulators.LongCounter;
import org.apache.flink.api.common.state.*;
import org.apache.flink.api.common.typeinfo.*;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;

/** Same continuous-input sources, phase barriers, sink and timing boundaries for both methods.
 * A single-worker full rescan baseline, not an optimized SQL engine.
 */
public class Q4MaintenanceComparison {
    private static class Plan {
        List<List<Update<Order>>> orders=new ArrayList<>();
        List<List<Update<Lineitem>>> lines=new ArrayList<>();
        List<Map<String,Integer>> snapshots=new ArrayList<>();
        Plan(){for(int i=0;i<3;i++){orders.add(new ArrayList<>());lines.add(new ArrayList<>());}}
        long count(int phase){return orders.get(phase).size()+lines.get(phase).size();}
        long[][] expected(){return new long[][]{{count(0)},{count(1)},{count(2)}};}
    }
    public static class TimedMembership extends Q4ParallelThroughputExperiment.BarrierMembership {
        private final long measuredStart;
        private transient long seen;
        private transient LongCounter service;
        public TimedMembership(long[][] expected){super(expected);measuredStart=expected[0][0]+expected[1][0];}
        @Override public void open(Configuration configuration)throws Exception{
            super.open(configuration);service=getRuntimeContext().getLongCounter("operator-nanos");
        }
        @Override public void processElement1(Update<Order> event,Context context,Collector<Update<Order>> out)throws Exception{
            boolean timed=seen>=measuredStart;long start=timed?System.nanoTime():0;
            super.processElement1(event,context,out);seen++;
            if(timed)service.add(System.nanoTime()-start);
        }
        @Override public void processElement2(Update<Lineitem> event,Context context,Collector<Update<Order>> out)throws Exception{
            boolean timed=seen>=measuredStart;long start=timed?System.nanoTime():0;
            super.processElement2(event,context,out);seen++;
            if(timed)service.add(System.nanoTime()-start);
        }
    }
    public static class TimedPriority extends Q4ParallelThroughputExperiment.BarrierPriorityCounter {
        private transient int phase,markers;
        private transient LongCounter service;
        @Override public void open(Configuration configuration)throws Exception{
            super.open(configuration);service=getRuntimeContext().getLongCounter("operator-nanos");
        }
        @Override public void processElement(Update<Order> event,Context context,Collector<String> out)throws Exception{
            boolean timed=phase==2;long start=timed?System.nanoTime():0;
            super.processElement(event,context,out);
            if(timed)service.add(System.nanoTime()-start);
            if(event.getData().getOrderKey()==Integer.MIN_VALUE && ++markers==5){markers=0;phase++;}
        }
    }
    public static class FullRecompute extends KeyedCoProcessFunction<Integer,Update<Order>,Update<Lineitem>,String> {
        private final long[][] expected;
        private transient int phase;
        private transient long seen;
        private transient MapState<Integer,Order> orders;
        private transient MapState<String,Lineitem> lines;
        private transient MapState<String,Integer> previous;
        private transient LongCounter service,evaluations;
        public FullRecompute(long[][] expected){this.expected=expected;}
        @Override public void open(Configuration configuration)throws Exception{
            orders=getRuntimeContext().getMapState(new MapStateDescriptor<>("full-orders",Integer.class,Order.class));
            lines=getRuntimeContext().getMapState(new MapStateDescriptor<>("full-lines",String.class,Lineitem.class));
            previous=getRuntimeContext().getMapState(new MapStateDescriptor<>("full-result",String.class,Integer.class));
            service=getRuntimeContext().getLongCounter("operator-nanos");
            evaluations=getRuntimeContext().getLongCounter("full-evaluations");
            getRuntimeContext().getLongCounter("membership-subtasks").add(1);
        }
        @Override public void processElement1(Update<Order> event,Context context,Collector<String> out)throws Exception{
            boolean timed=phase==2;long start=timed?System.nanoTime():0;
            Order order=event.getData();
            if(event.getOperation()==Update.Operation.INSERT)orders.put(order.getOrderKey(),order);
            else orders.remove(order.getOrderKey());
            complete(out);
            if(timed)service.add(System.nanoTime()-start);
        }
        @Override public void processElement2(Update<Lineitem> event,Context context,Collector<String> out)throws Exception{
            boolean timed=phase==2;long start=timed?System.nanoTime():0;
            Lineitem item=event.getData();String identity=item.getOrderKey()+":"+item.getLineNumber();
            if(event.getOperation()==Update.Operation.INSERT)lines.put(identity,item);else lines.remove(identity);
            complete(out);
            if(timed)service.add(System.nanoTime()-start);
        }
        private void recompute(Collector<String> out)throws Exception{
            Set<Integer> qualifying=new HashSet<>();
            for(Lineitem item:lines.values())if(item.getCommitDate().compareTo(item.getReceiptDate())<0)
                qualifying.add(item.getOrderKey());
            Map<String,Integer> result=new TreeMap<>();
            for(Order order:orders.values())if(order.getOrderDate().compareTo("1993-07-01")>=0
                    && order.getOrderDate().compareTo("1993-10-01")<0 && qualifying.contains(order.getOrderKey()))
                result.put(order.getPriority(),result.getOrDefault(order.getPriority(),0)+1);
            Map<String,Integer> old=new TreeMap<>();
            for(Map.Entry<String,Integer> entry:previous.entries())old.put(entry.getKey(),entry.getValue());
            Set<String> groups=new TreeSet<>(old.keySet());groups.addAll(result.keySet());
            for(String group:groups)if(!Objects.equals(old.getOrDefault(group,0),result.getOrDefault(group,0)))
                out.collect(group+" -> "+result.getOrDefault(group,0));
            previous.clear();
            for(Map.Entry<String,Integer> entry:result.entrySet())previous.put(entry.getKey(),entry.getValue());
            evaluations.add(1);
        }
        private void complete(Collector<String> out)throws Exception{
            if(phase>=3)throw new IllegalStateException("Extra input after final phase");
            getRuntimeContext().getLongCounter("membership-phase-"+phase).add(1);
            boolean end=++seen==expected[phase][0];
            if(phase>0 || end)recompute(out); // Exclude repeated recomputation during bulk initial loading.
            if(end){
                for(String group:new String[]{"1-URGENT","2-HIGH","3-MEDIUM","4-NOT SPECIFIED","5-LOW"})
                    out.collect("@B\t"+phase+"\t0\t"+group);
                phase++;seen=0;
            }
        }
    }
    private static Map<String,Integer> snapshot(Path file)throws Exception{
        Map<String,Integer> result=new TreeMap<>();
        for(String row:Files.readAllLines(file,StandardCharsets.UTF_8)){
            String[] fields=row.split("\t");result.put(fields[0],Integer.parseInt(fields[1]));
        }return result;
    }
    private static Plan load(Path data,Path workload)throws Exception{
        Plan plan=new Plan();
        try(BufferedReader reader=Files.newBufferedReader(data.resolve("orders.tbl"),StandardCharsets.UTF_8)){
            String row;while((row=reader.readLine())!=null){String[] f=row.split("\\|",-1);
                plan.orders.get(0).add(new Update<Order>(Update.Operation.INSERT,
                        new Order(Integer.parseInt(f[0]),f[5],f[4])));}
        }
        try(BufferedReader reader=Files.newBufferedReader(data.resolve("lineitem.tbl"),StandardCharsets.UTF_8)){
            String row;while((row=reader.readLine())!=null){String[] f=row.split("\\|",-1);
                plan.lines.get(0).add(new Update<Lineitem>(Update.Operation.INSERT,
                        new Lineitem(Integer.parseInt(f[0]),Integer.parseInt(f[3]),f[11],f[12])));}
        }
        try(BufferedReader reader=Files.newBufferedReader(workload.resolve("workload.tsv"),StandardCharsets.UTF_8)){
            reader.readLine();String row;while((row=reader.readLine())!=null){String[] f=row.split("\t",-1);
                int phase=Integer.parseInt(f[0]);Update.Operation op=Update.Operation.valueOf(f[2]);
                if("orders".equals(f[1]))plan.orders.get(phase).add(new Update<Order>(op,
                        new Order(Integer.parseInt(f[3]),f[5],f[6])));
                else plan.lines.get(phase).add(new Update<Lineitem>(op,
                        new Lineitem(Integer.parseInt(f[3]),Integer.parseInt(f[4]),f[7],f[8])));
            }
        }
        for(int phase=0;phase<3;phase++)plan.snapshots.add(snapshot(workload.resolve("expected-phase-"+phase+".tsv")));
        return plan;
    }
    private static long counter(JobExecutionResult job,String name){
        Long value=job.getAccumulatorResult(name);if(value==null)throw new AssertionError("Missing "+name);return value;
    }
    private static void check(JobExecutionResult job,String name,long expected){
        if(counter(job,name)!=expected)throw new AssertionError(name+" mismatch");
    }
    private static String run(Plan plan,Path output,boolean incremental,int repetition)throws Exception{
        String method=incremental?"incremental":"full_recompute";
        Path run=output.resolve("r"+repetition+"-"+method);Files.createDirectory(run);
        StreamExecutionEnvironment env=StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);env.setMaxParallelism(128);env.setBufferTimeout(0);
        DataStream<Update<Order>> orders=env.addSource(new Q4ParallelThroughputExperiment.OrderSource(plan.orders,run.toString()),
                TypeInformation.of(new TypeHint<Update<Order>>(){})).setParallelism(1);
        DataStream<Update<Lineitem>> lines=env.addSource(new Q4ParallelThroughputExperiment.LineSource(plan.lines,run.toString()),
                TypeInformation.of(new TypeHint<Update<Lineitem>>(){})).setParallelism(1);
        DataStream<String> result;
        if(incremental)result=orders.connect(lines).keyBy(e->e.getData().getOrderKey(),e->e.getData().getOrderKey())
                .process(new TimedMembership(plan.expected())).setMaxParallelism(128)
                .keyBy(e->e.getData().getPriority()).process(new TimedPriority()).setMaxParallelism(128);
        else result=orders.connect(lines).keyBy(e->0,e->0).process(new FullRecompute(plan.expected()));
        result.addSink(new Q4ParallelThroughputExperiment.PhaseSink(1,run.toString(),plan.snapshots)).setParallelism(1);
        Files.write(run.resolve("execution-plan.json"),env.getExecutionPlan().getBytes(StandardCharsets.UTF_8));
        JobExecutionResult job=env.execute("Q4 maintenance comparison "+method+" r="+repetition);
        check(job,"verified-phases",3);check(job,"membership-subtasks",1);
        if(incremental)check(job,"priority-subtasks",1);
        else check(job,"full-evaluations",plan.count(1)+plan.count(2)+1);
        for(int phase=0;phase<3;phase++){
            check(job,"source-phase-"+phase,plan.count(phase));check(job,"membership-phase-"+phase,plan.count(phase));
            if(!snapshot(run.resolve("snapshot-phase-"+phase+".tsv")).equals(plan.snapshots.get(phase)))
                throw new AssertionError("Final exported snapshot mismatch");
        }
        long start=Long.parseLong(new String(Files.readAllBytes(run.resolve("start-nanos.txt")),StandardCharsets.UTF_8));
        long finish=Long.parseLong(new String(Files.readAllBytes(run.resolve("phase-2-ready")),StandardCharsets.UTF_8));
        if(finish<=start)throw new AssertionError("Invalid measured interval");
        String row=String.format(Locale.ROOT,"%s,%d,%d,%d,%d,%d,%.6f,%.6f,%d,PASS",method,repetition,
                plan.orders.get(0).size(),plan.lines.get(0).size(),plan.count(1),plan.count(2),
                (finish-start)/1e6,counter(job,"operator-nanos")/1e6,counter(job,"result-phase-2"));
        System.out.println("MAINTENANCE COMPARISON RESULT "+row);return row;
    }
    public static void main(String[] args)throws Exception{
        if(args.length<3)throw new IllegalArgumentException("data workload NEW-output [repetitions]");
        Path data=Paths.get(args[0]).toAbsolutePath(),workload=Paths.get(args[1]).toAbsolutePath(),
                output=Paths.get(args[2]).toAbsolutePath();
        int repetitions=args.length>3?Integer.parseInt(args[3]):5;
        Files.createDirectory(output);Plan plan=load(data,workload);
        List<String> rows=new ArrayList<>();
        rows.add("method,repetition,orders,lineitems,warmup_updates,measured_updates,elapsed_ms,operator_ms,result_updates,status");
        for(int r=1;r<=repetitions;r++){
            boolean first=r%2==1;
            rows.add(run(plan,output,first,r));Files.write(output.resolve("results.csv"),rows,StandardCharsets.UTF_8);
            rows.add(run(plan,output,!first,r));Files.write(output.resolve("results.csv"),rows,StandardCharsets.UTF_8);
        }
        System.out.println("Q4 MAINTENANCE COMPARISON PASS: "+repetitions+" repetitions x 2 methods, three SQL snapshots each");
    }
}
