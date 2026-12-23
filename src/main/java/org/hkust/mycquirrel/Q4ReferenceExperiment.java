package org.hkust.mycquirrel;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.common.typeinfo.*;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;
import org.apache.flink.util.Collector;

/** Single-host reference/fused/full comparison. Explicit end markers handle empty partitions.
 * Test controls never enter production state. All methods use identical sources and SQL sink.
 */
public class Q4ReferenceExperiment {
    static final int MAX=128;
    static final String[] GROUPS={"1-URGENT","2-HIGH","3-MEDIUM","4-NOT SPECIFIED","5-LOW"};
    static class Plan {
        List<List<Update<Order>>> orders=new ArrayList<>();
        List<List<Update<Lineitem>>> lines=new ArrayList<>();
        List<Map<String,Integer>> snapshots=new ArrayList<>();
        Plan(){for(int i=0;i<3;i++){orders.add(new ArrayList<>());lines.add(new ArrayList<>());}}
        long count(int phase){return orders.get(phase).size()+lines.get(phase).size();}
    }
    static void cpuAudit(String directory,String operator,int index)throws Exception {
        Path status=Paths.get("/proc/thread-self/status");
        if(Files.exists(status))Files.write(Paths.get(directory,"cpu-"+operator+"-"+index+".txt"),Files.readAllBytes(status));
    }
    static int[] routing(int p) {
        int[] keys=new int[p];Arrays.fill(keys,0);
        for(int key=-1;Arrays.stream(keys).anyMatch(x->x==0);key--) {
            int index=KeyGroupRangeAssignment.assignKeyToParallelOperator(key,MAX,p);
            if(keys[index]==0)keys[index]=key;
        }return keys;
    }
    public static class OrdersSource extends RichSourceFunction<Update<Order>> {
        private final List<List<Update<Order>>> phases; private final String directory; private final int[] keys;
        private volatile boolean running=true;
        OrdersSource(List<List<Update<Order>>> phases,String directory,int[] keys){this.phases=phases;this.directory=directory;this.keys=keys;}
        @Override public void run(SourceContext<Update<Order>> context)throws Exception{
            for(int phase=0;phase<3;phase++){
                if(phase==2)Q4ParallelThroughputExperiment.startMeasured(Paths.get(directory));
                for(Update<Order> event:phases.get(phase)){
                    if(!running)return;context.collect(event);
                    getRuntimeContext().getLongCounter("source-orders-phase-"+phase).add(1);
                }
                for(int key:keys)context.collect(new Update<Order>(Update.Operation.INSERT,new Order(key,"@END","B:"+phase)));
                Q4ParallelThroughputExperiment.waitFor(Paths.get(directory,"phase-"+phase+"-ready"));
            }
        }
        @Override public void cancel(){running=false;}
    }
    public static class LinesSource extends RichSourceFunction<Update<Lineitem>> {
        private final List<List<Update<Lineitem>>> phases; private final String directory; private final int[] keys;
        private volatile boolean running=true;
        LinesSource(List<List<Update<Lineitem>>> phases,String directory,int[] keys){this.phases=phases;this.directory=directory;this.keys=keys;}
        @Override public void run(SourceContext<Update<Lineitem>> context)throws Exception{
            for(int phase=0;phase<3;phase++){
                if(phase==2)Q4ParallelThroughputExperiment.startMeasured(Paths.get(directory));
                for(Update<Lineitem> event:phases.get(phase)){
                    if(!running)return;context.collect(event);
                    getRuntimeContext().getLongCounter("source-lines-phase-"+phase).add(1);
                }
                for(int key:keys)context.collect(new Update<Lineitem>(Update.Operation.INSERT,new Lineitem(key,phase,"@END","")));
                Q4ParallelThroughputExperiment.waitFor(Paths.get(directory,"phase-"+phase+"-ready"));
            }
        }
        @Override public void cancel(){running=false;}
    }
    public static class BarrierLeaf extends Q4OrdersLeafFunction {
        private final int[] keys; private final String directory; private transient int phase,index;
        BarrierLeaf(int[] keys,String directory){this.keys=keys;this.directory=directory;}
        @Override public void open(Configuration config)throws Exception{
            super.open(config);index=getRuntimeContext().getIndexOfThisSubtask();cpuAudit(directory,"leaf",index);
        }
        @Override public void processElement(Update<Order> event,Context context,Collector<Q4OrderStatus> out)throws Exception{
            if(event.getData().getOrderKey()<0){
                if(!event.getData().getOrderDate().equals("B:"+phase))throw new AssertionError("Leaf phase mismatch");
                for(int key:keys)out.collect(new Q4OrderStatus(Q4OrderStatus.Status.SET_ALIVE,
                        new Order(key,"@END","B:"+phase+":"+index)));
                getRuntimeContext().getLongCounter("reference-leaf-ends").add(1);phase++;
            }else{
                super.processElement(event,context,out);
                getRuntimeContext().getLongCounter("leaf-orders-phase-"+phase).add(1);
            }
        }
    }
    public static class BarrierRoot extends Q4LineitemRootFunction {
        private final int p; private final String directory; private transient int phase,index; private transient boolean lineEnd;
        private transient Set<Integer> leafEnds;
        BarrierRoot(int p,String directory){this.p=p;this.directory=directory;}
        @Override public void open(Configuration config)throws Exception{
            super.open(config);index=getRuntimeContext().getIndexOfThisSubtask();leafEnds=new HashSet<>();cpuAudit(directory,"root",index);
        }
        private void complete(Collector<Q4JoinDelta> out){
            if(lineEnd && leafEnds.size()==p){
                for(String group:GROUPS)out.collect(new Q4JoinDelta(Update.Operation.INSERT,
                        new Order(Integer.MIN_VALUE,group,"B:"+phase+":"+index),
                        new Lineitem(Integer.MIN_VALUE,phase,"@END","")));
                getRuntimeContext().getLongCounter("reference-root-ends").add(1);
                phase++;lineEnd=false;leafEnds.clear();
            }
        }
        @Override public void processElement1(Q4OrderStatus event,Context context,Collector<Q4JoinDelta> out)throws Exception{
            if(event.getOrder().getOrderKey()<0){
                String[] f=event.getOrder().getOrderDate().split(":");
                if(Integer.parseInt(f[1])!=phase || !leafEnds.add(Integer.parseInt(f[2])))
                    throw new AssertionError("Root leaf marker mismatch");
                complete(out);
            }else super.processElement1(event,context,out);
        }
        @Override public void processElement2(Update<Lineitem> event,Context context,Collector<Q4JoinDelta> out)throws Exception{
            if(event.getData().getOrderKey()<0){
                if(event.getData().getLineNumber()!=phase || lineEnd)throw new AssertionError("Root line marker mismatch");
                lineEnd=true;complete(out);
            }else{
                super.processElement2(event,context,out);
                getRuntimeContext().getLongCounter("root-lines-phase-"+phase).add(1);
            }
        }
    }
    public static class BarrierDistinct extends Q4CountDistinctFunction {
        private final String directory;
        BarrierDistinct(String directory){this.directory=directory;}
        @Override public void open(Configuration config)throws Exception{
            super.open(config);cpuAudit(directory,"distinct",getRuntimeContext().getIndexOfThisSubtask());
        }
        @Override public void processElement(Q4JoinDelta event,Context context,Collector<String> out)throws Exception{
            if(event.getOrder().getOrderKey()==Integer.MIN_VALUE){
                String[] f=event.getOrder().getOrderDate().split(":");
                out.collect("@B\t"+f[1]+"\t"+f[2]+"\t"+event.getOrder().getPriority());
            }else super.processElement(event,context,out);
        }
    }
    public static class BarrierFused extends Q4MembershipFunction {
        private transient int phase,index; private transient boolean orderEnd,lineEnd;
        @Override public void open(Configuration config)throws Exception{
            super.open(config);index=getRuntimeContext().getIndexOfThisSubtask();
            getRuntimeContext().getLongCounter("membership-subtasks").add(1);
        }
        private void complete(Collector<Update<Order>> out){
            if(orderEnd && lineEnd){
                for(String group:GROUPS)out.collect(new Update<Order>(Update.Operation.INSERT,
                        new Order(Integer.MIN_VALUE,group,"B:"+phase+":"+index)));
                phase++;orderEnd=false;lineEnd=false;
            }
        }
        @Override public void processElement1(Update<Order> event,Context ctx,Collector<Update<Order>> out)throws Exception{
            if(event.getData().getOrderKey()<0){
                if(!event.getData().getOrderDate().equals("B:"+phase)||orderEnd)throw new AssertionError("Fused order end mismatch");
                orderEnd=true;complete(out);
            }else{super.processElement1(event,ctx,out);getRuntimeContext().getLongCounter("fused-input-phase-"+phase).add(1);}
        }
        @Override public void processElement2(Update<Lineitem> event,Context ctx,Collector<Update<Order>> out)throws Exception{
            if(event.getData().getOrderKey()<0){
                if(event.getData().getLineNumber()!=phase||lineEnd)throw new AssertionError("Fused line end mismatch");
                lineEnd=true;complete(out);
            }else{super.processElement2(event,ctx,out);getRuntimeContext().getLongCounter("fused-input-phase-"+phase).add(1);}
        }
    }
    public static class FullBaseline extends Q4MaintenanceComparison.FullRecompute {
        FullBaseline(long[][] expected){super(expected);}
        @Override public void processElement1(Update<Order> e,Context ctx,Collector<String> out)throws Exception{
            if(e.getData().getOrderKey()>=0)super.processElement1(e,ctx,out);
        }
        @Override public void processElement2(Update<Lineitem> e,Context ctx,Collector<String> out)throws Exception{
            if(e.getData().getOrderKey()>=0)super.processElement2(e,ctx,out);
        }
    }
    static Map<String,Integer> snapshot(Path file)throws Exception{
        Map<String,Integer> values=new TreeMap<>();
        for(String row:Files.readAllLines(file,StandardCharsets.UTF_8)){
            String[] f=row.split("\t");values.put(f[0],Integer.parseInt(f[1]));
        }return values;
    }
    static Plan load(Path data,Path workload)throws Exception{
        Plan plan=new Plan();
        try(BufferedReader r=Files.newBufferedReader(data.resolve("orders.tbl"),StandardCharsets.UTF_8)){
            String row;while((row=r.readLine())!=null){String[] f=row.split("\\|",-1);
                plan.orders.get(0).add(new Update<Order>(Update.Operation.INSERT,new Order(Integer.parseInt(f[0]),f[5],f[4])));}
        }
        try(BufferedReader r=Files.newBufferedReader(data.resolve("lineitem.tbl"),StandardCharsets.UTF_8)){
            String row;while((row=r.readLine())!=null){String[] f=row.split("\\|",-1);
                plan.lines.get(0).add(new Update<Lineitem>(Update.Operation.INSERT,
                        new Lineitem(Integer.parseInt(f[0]),Integer.parseInt(f[3]),f[11],f[12])));}
        }
        try(BufferedReader r=Files.newBufferedReader(workload.resolve("workload.tsv"),StandardCharsets.UTF_8)){
            r.readLine();String row;while((row=r.readLine())!=null){String[] f=row.split("\t",-1);
                int phase=Integer.parseInt(f[0]);Update.Operation op=Update.Operation.valueOf(f[2]);
                if("orders".equals(f[1]))plan.orders.get(phase).add(new Update<Order>(op,new Order(Integer.parseInt(f[3]),f[5],f[6])));
                else if("lineitem".equals(f[1]))plan.lines.get(phase).add(new Update<Lineitem>(op,
                        new Lineitem(Integer.parseInt(f[3]),Integer.parseInt(f[4]),f[7],f[8])));
                else throw new IllegalArgumentException("Unknown relation");
            }
        }
        for(int phase=0;phase<3;phase++){
            for(Update<Order> e:plan.orders.get(phase))if(e.getData().getOrderKey()<0)throw new IllegalArgumentException("Reserved test key");
            for(Update<Lineitem> e:plan.lines.get(phase))if(e.getData().getOrderKey()<0)throw new IllegalArgumentException("Reserved test key");
            plan.snapshots.add(snapshot(workload.resolve("expected-phase-"+phase+".tsv")));
        }return plan;
    }
    static long counter(JobExecutionResult job,String name){Long n=job.getAccumulatorResult(name);return n==null?0:n;}
    static void check(JobExecutionResult job,String name,long expected){
        if(counter(job,name)!=expected)throw new AssertionError(name+": "+counter(job,name)+" != "+expected);
    }
    static String run(Plan plan,Path output,int p,int r,String method)throws Exception{
        Path run=output.resolve("r"+r+"-p"+p+"-"+method);Files.createDirectory(run);
        StreamExecutionEnvironment env=StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(p);env.setMaxParallelism(MAX);env.setBufferTimeout(0);
        int[] keys=routing(p);
        DataStream<Update<Order>> orders=env.addSource(new OrdersSource(plan.orders,run.toString(),keys),
                TypeInformation.of(new TypeHint<Update<Order>>(){})).setParallelism(1).name("Common Orders phase source");
        DataStream<Update<Lineitem>> lines=env.addSource(new LinesSource(plan.lines,run.toString(),keys),
                TypeInformation.of(new TypeHint<Update<Lineitem>>(){})).setParallelism(1).name("Common Lineitem phase source");
        DataStream<String> result;
        if(method.equals("reference"))result=Q4CquirrelReferencePipeline.build(orders,lines,
                new BarrierLeaf(keys,run.toString()),new BarrierRoot(p,run.toString()),new BarrierDistinct(run.toString()));
        else if(method.equals("fused"))result=orders.connect(lines).keyBy(e->e.getData().getOrderKey(),e->e.getData().getOrderKey())
                .process(new BarrierFused()).name("Fused membership")
                .keyBy(e->e.getData().getPriority()).process(new Q4ParallelThroughputExperiment.BarrierPriorityCounter());
        else if(method.equals("full"))result=orders.connect(lines).keyBy(e->0,e->0)
                .process(new FullBaseline(new long[][]{{plan.count(0)},{plan.count(1)},{plan.count(2)}}));
        else throw new IllegalArgumentException("Unknown method");
        result.addSink(new Q4ParallelThroughputExperiment.PhaseSink(p,run.toString(),plan.snapshots)).setParallelism(1);
        Files.write(run.resolve("execution-plan.json"),env.getExecutionPlan().getBytes(StandardCharsets.UTF_8));
        JobExecutionResult job=env.execute("Q4 "+method+" p="+p+" r="+r);
        check(job,"verified-phases",3);
        for(int phase=0;phase<3;phase++){
            check(job,"source-orders-phase-"+phase,plan.orders.get(phase).size());
            check(job,"source-lines-phase-"+phase,plan.lines.get(phase).size());
            if(method.equals("reference")){
                check(job,"leaf-orders-phase-"+phase,plan.orders.get(phase).size());
                check(job,"root-lines-phase-"+phase,plan.lines.get(phase).size());
            }else if(method.equals("fused"))check(job,"fused-input-phase-"+phase,plan.count(phase));
            else check(job,"membership-phase-"+phase,plan.count(phase));
            if(!snapshot(run.resolve("snapshot-phase-"+phase+".tsv")).equals(plan.snapshots.get(phase)))throw new AssertionError("Export mismatch");
        }
        if(method.equals("reference")){
            check(job,"reference-leaf-subtasks",p);check(job,"reference-root-subtasks",p);check(job,"reference-distinct-subtasks",p);
            check(job,"reference-leaf-ends",3*p);check(job,"reference-root-ends",3*p);
            check(job,"reference-status-updates",counter(job,"reference-set-alive")+counter(job,"reference-set-on-hold"));
            check(job,"reference-distinct-inputs",counter(job,"reference-join-additions")+counter(job,"reference-join-removals"));
        }else if(method.equals("full"))check(job,"full-evaluations",1+plan.count(1)+plan.count(2));
        Files.write(run.resolve("accumulators.txt"),job.getAllAccumulatorResults().toString().getBytes(StandardCharsets.UTF_8));
        long start=Long.parseLong(new String(Files.readAllBytes(run.resolve("start-nanos.txt")),StandardCharsets.UTF_8));
        long finish=Long.parseLong(new String(Files.readAllBytes(run.resolve("phase-2-ready")),StandardCharsets.UTF_8));
        if(finish<=start)throw new AssertionError("Invalid timing");
        String row=String.format(Locale.ROOT,"%s,%d,%d,%d,%d,%d,%d,%.6f,%.3f,%d,PASS",method,p,r,
                plan.orders.get(0).size(),plan.lines.get(0).size(),plan.count(1),plan.count(2),
                (finish-start)/1e6,plan.count(2)*1e9/(finish-start),counter(job,"result-phase-2"));
        System.out.println("REFERENCE EXPERIMENT RESULT "+row);return row;
    }
    public static void main(String[] args)throws Exception{
        if(args.length<6)throw new IllegalArgumentException("data workload NEW-output repetitions parallelism method(reference|fused|full)");
        Path data=Paths.get(args[0]).toAbsolutePath(),workload=Paths.get(args[1]).toAbsolutePath(),output=Paths.get(args[2]).toAbsolutePath();
        int repetitions=Integer.parseInt(args[3]),p=Integer.parseInt(args[4]);String method=args[5];
        if(repetitions<1 || !(p==1||p==2||p==4) || (method.equals("full") && p!=1))throw new IllegalArgumentException("Invalid configuration");
        Files.createDirectory(output);Plan plan=load(data,workload);List<String> rows=new ArrayList<>();
        rows.add("method,parallelism,repetition,orders,lineitems,warmup_updates,measured_updates,elapsed_ms,observed_updates_per_second,result_updates,status");
        for(int r=1;r<=repetitions;r++){
            rows.add(run(plan,output,p,r,method));Files.write(output.resolve("results.csv"),rows,StandardCharsets.UTF_8);
        }
        System.out.println("Q4 REFERENCE EXPERIMENT PASS: "+method+" p="+p+", "+repetitions+" runs, three SQL snapshots each");
    }
}
