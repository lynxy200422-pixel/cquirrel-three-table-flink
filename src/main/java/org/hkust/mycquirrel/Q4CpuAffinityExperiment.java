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
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.util.Collector;

/** Single-host phased benchmark. Continuous input within each phase; no per-record acknowledgement.
 * Test-only barriers flow through every priority channel to ensure result completion.
 */
public class Q4CpuAffinityExperiment {
    private static final int MAX_PARALLELISM=128;
    private static final String[] PRIORITIES={"1-URGENT","2-HIGH","3-MEDIUM","4-NOT SPECIFIED","5-LOW"};
    private static class Plan {
        List<List<Update<Order>>> orders=new ArrayList<>();
        List<List<Update<Lineitem>>> lines=new ArrayList<>();
        List<Map<String,Integer>> snapshots=new ArrayList<>();
        Plan() {for(int i=0;i<3;i++){orders.add(new ArrayList<>());lines.add(new ArrayList<>());}}
    }
    static void atomicWrite(Path path,String value) throws Exception {
        Path temporary=path.resolveSibling(path.getFileName()+".tmp-"+UUID.randomUUID());
        Files.write(temporary,value.getBytes(StandardCharsets.UTF_8));
        Files.move(temporary,path,StandardCopyOption.ATOMIC_MOVE);
    }
    static void waitFor(Path file) throws Exception {
        long deadline=System.nanoTime()+300000000000L;
        while(!Files.exists(file)) {
            if(System.nanoTime()>deadline)throw new IllegalStateException("Timeout waiting for "+file);
            Thread.sleep(5);
        }
    }
    static void startMeasured(Path run) throws Exception {
        try {
            Files.createFile(run.resolve("start-claim"));
            atomicWrite(run.resolve("start-nanos.txt"),Long.toString(System.nanoTime()));
        } catch(FileAlreadyExistsException anotherSource) { /* Other source sets shared local timestamp. */ }
        waitFor(run.resolve("start-nanos.txt"));
    }
    public static class OrderSource extends RichSourceFunction<Update<Order>> {
        private final List<List<Update<Order>>> phases;
        private final String directory;
        private volatile boolean running=true;
        public OrderSource(List<List<Update<Order>>> phases,String directory){this.phases=phases;this.directory=directory;}
        @Override public void run(SourceContext<Update<Order>> context)throws Exception{
            Path run=Paths.get(directory);
            for(int phase=0;phase<3;phase++){
                if(phase==2)startMeasured(run);
                for(Update<Order> event:phases.get(phase)){
                    if(!running)return;
                    context.collect(event);
                    getRuntimeContext().getLongCounter("source-phase-"+phase).add(1);
                }
                waitFor(run.resolve("phase-"+phase+"-ready"));
            }
        }
        @Override public void cancel(){running=false;}
    }
    public static class LineSource extends RichSourceFunction<Update<Lineitem>> {
        private final List<List<Update<Lineitem>>> phases;
        private final String directory;
        private volatile boolean running=true;
        public LineSource(List<List<Update<Lineitem>>> phases,String directory){this.phases=phases;this.directory=directory;}
        @Override public void run(SourceContext<Update<Lineitem>> context)throws Exception{
            Path run=Paths.get(directory);
            for(int phase=0;phase<3;phase++){
                if(phase==2)startMeasured(run);
                for(Update<Lineitem> event:phases.get(phase)){
                    if(!running)return;
                    context.collect(event);
                    getRuntimeContext().getLongCounter("source-phase-"+phase).add(1);
                }
                waitFor(run.resolve("phase-"+phase+"-ready"));
            }
        }
        @Override public void cancel(){running=false;}
    }
    public static class BarrierMembership extends Q4MembershipFunction {
        private final long[][] expected;
        private transient long seen;
        private transient int phase,index;
        public BarrierMembership(long[][] expected){this.expected=expected;}
        @Override public void open(Configuration parameters)throws Exception{
            super.open(parameters);
            index=getRuntimeContext().getIndexOfThisSubtask();
            if(getRuntimeContext().getMaxNumberOfParallelSubtasks()!=MAX_PARALLELISM)
                throw new IllegalStateException("Unexpected key-group configuration");
            getRuntimeContext().getLongCounter("membership-subtasks").add(1);
        }
        private void complete(Collector<Update<Order>> out)throws Exception{
            if(phase>=3)throw new IllegalStateException("Unexpected input after final phase");
            getRuntimeContext().getLongCounter("membership-phase-"+phase).add(1);
            if(++seen==expected[phase][index]){
                // Reserved test identity. The priority itself is the routing key, so markers
                // follow preceding contributions from this worker on each priority channel.
                for(String priority:PRIORITIES)out.collect(new Update<Order>(Update.Operation.INSERT,
                        new Order(Integer.MIN_VALUE,priority,"B:"+phase+":"+index)));
                phase++;seen=0;
            }
        }
        @Override public void processElement1(Update<Order> event,Context context,
                Collector<Update<Order>> out)throws Exception{
            super.processElement1(event,context,out);complete(out);
        }
        @Override public void processElement2(Update<Lineitem> event,Context context,
                Collector<Update<Order>> out)throws Exception{
            super.processElement2(event,context,out);complete(out);
        }
    }
    public static class BarrierPriorityCounter extends IncrementalPriorityCounter {
        @Override public void open(Configuration configuration)throws Exception{
            super.open(configuration);getRuntimeContext().getLongCounter("priority-subtasks").add(1);
        }
        @Override public void processElement(Update<Order> event,Context context,Collector<String> out)throws Exception{
            if(event.getData().getOrderKey()==Integer.MIN_VALUE){
                String[] fields=event.getData().getOrderDate().split(":");
                out.collect("@B\t"+fields[1]+"\t"+fields[2]+"\t"+event.getData().getPriority());
            }else super.processElement(event,context,out);
        }
    }
    public static class PhaseSink extends RichSinkFunction<String> {
        private final int parallelism;
        private final String directory;
        private final List<Map<String,Integer>> expected;
        private transient Map<String,Integer> snapshot;
        private transient Set<String> barriers;
        private transient int phase;
        public PhaseSink(int parallelism,String directory,List<Map<String,Integer>> expected){
            this.parallelism=parallelism;this.directory=directory;this.expected=expected;
        }
        @Override public void open(Configuration configuration){snapshot=new TreeMap<>();barriers=new HashSet<>();}
        @Override public void invoke(String row,Context context)throws Exception{
            if(row.startsWith("@B\t")){
                String[] fields=row.split("\t");
                if(Integer.parseInt(fields[1])!=phase)throw new IllegalStateException("Unexpected barrier phase");
                if(!barriers.add(fields[2]+":"+fields[3]))throw new IllegalStateException("Duplicate barrier");
                if(barriers.size()==parallelism*PRIORITIES.length){
                    long finish=System.nanoTime();
                    if(!snapshot.equals(expected.get(phase)))throw new AssertionError("SQL mismatch in phase "+phase
                            +": Flink="+snapshot+", SQL="+expected.get(phase));
                    StringBuilder values=new StringBuilder();
                    for(Map.Entry<String,Integer> e:snapshot.entrySet())values.append(e.getKey()).append('\t')
                            .append(e.getValue()).append('\n');
                    Path run=Paths.get(directory);
                    atomicWrite(run.resolve("snapshot-phase-"+phase+".tsv"),values.toString());
                    atomicWrite(run.resolve("phase-"+phase+"-ready"),Long.toString(finish));
                    getRuntimeContext().getLongCounter("verified-phases").add(1);
                    phase++;barriers.clear();
                }
            }else{
                String[] fields=row.split(" -> ");int count=Integer.parseInt(fields[1]);
                if(count<0)throw new AssertionError("Negative priority count");
                if(count==0)snapshot.remove(fields[0]);else snapshot.put(fields[0],count);
                getRuntimeContext().getLongCounter("result-phase-"+phase).add(1);
            }
        }
    }
    private static Map<String,Integer> snapshot(Path path)throws Exception{
        Map<String,Integer> result=new TreeMap<>();
        for(String row:Files.readAllLines(path,StandardCharsets.UTF_8)){
            String[] f=row.split("\t");result.put(f[0],Integer.parseInt(f[1]));
        }return result;
    }
    private static Plan load(Path data,Path workload)throws Exception{
        Plan plan=new Plan();
        try(BufferedReader r=Files.newBufferedReader(data.resolve("orders.tbl"),StandardCharsets.UTF_8)){
            String row;while((row=r.readLine())!=null){String[] f=row.split("\\|",-1);
                plan.orders.get(0).add(new Update<Order>(Update.Operation.INSERT,
                        new Order(Integer.parseInt(f[0]),f[5],f[4])));}
        }
        try(BufferedReader r=Files.newBufferedReader(data.resolve("lineitem.tbl"),StandardCharsets.UTF_8)){
            String row;while((row=r.readLine())!=null){String[] f=row.split("\\|",-1);
                plan.lines.get(0).add(new Update<Lineitem>(Update.Operation.INSERT,
                        new Lineitem(Integer.parseInt(f[0]),Integer.parseInt(f[3]),f[11],f[12])));}
        }
        try(BufferedReader r=Files.newBufferedReader(workload.resolve("workload.tsv"),StandardCharsets.UTF_8)){
            r.readLine();String row;while((row=r.readLine())!=null){String[] f=row.split("\t",-1);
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
    private static long[][] counts(Plan plan,int p){
        long[][] counts=new long[3][p];
        for(int phase=0;phase<3;phase++){
            for(Update<Order> e:plan.orders.get(phase))counts[phase][KeyGroupRangeAssignment
                    .assignKeyToParallelOperator(e.getData().getOrderKey(),MAX_PARALLELISM,p)]++;
            for(Update<Lineitem> e:plan.lines.get(phase))counts[phase][KeyGroupRangeAssignment
                    .assignKeyToParallelOperator(e.getData().getOrderKey(),MAX_PARALLELISM,p)]++;
            for(long value:counts[phase])if(value==0)throw new IllegalStateException("Each worker needs input in every phase");
        }return counts;
    }
    private static long accumulator(JobExecutionResult job,String name){
        Long value=job.getAccumulatorResult(name);return value==null ? 0 : value;
    }
    private static void check(JobExecutionResult job,String name,long expected){
        if(accumulator(job,name)!=expected)throw new AssertionError("Accumulator "+name+" mismatch");
    }
    private static String run(Plan plan,Path output,int p,int repetition)throws Exception{
        Path run=output.resolve("r"+repetition+"-p"+p);Files.createDirectory(run);
        StreamExecutionEnvironment env=StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(p);env.setMaxParallelism(MAX_PARALLELISM);env.setBufferTimeout(0);
        DataStream<Update<Order>> orders=env.addSource(new OrderSource(plan.orders,run.toString()),
                TypeInformation.of(new TypeHint<Update<Order>>(){})).setParallelism(1).name("Order phase source");
        DataStream<Update<Lineitem>> lines=env.addSource(new LineSource(plan.lines,run.toString()),
                TypeInformation.of(new TypeHint<Update<Lineitem>>(){})).setParallelism(1).name("Lineitem phase source");
        orders.connect(lines).keyBy(e->e.getData().getOrderKey(),e->e.getData().getOrderKey())
                .process(new BarrierMembership(counts(plan,p))).setMaxParallelism(MAX_PARALLELISM)
                .keyBy(e->e.getData().getPriority()).process(new BarrierPriorityCounter()).setMaxParallelism(MAX_PARALLELISM)
                .addSink(new PhaseSink(p,run.toString(),plan.snapshots)).setParallelism(1).name("Phase snapshot validation");
        Files.write(run.resolve("execution-plan.json"),env.getExecutionPlan().getBytes(StandardCharsets.UTF_8));
        JobExecutionResult job=env.execute("Q4 phased continuous-input experiment p="+p+" r="+repetition);
        check(job,"membership-subtasks",p);check(job,"priority-subtasks",p);check(job,"verified-phases",3);
        for(int phase=0;phase<3;phase++){
            long events=plan.orders.get(phase).size()+plan.lines.get(phase).size();
            check(job,"source-phase-"+phase,events);check(job,"membership-phase-"+phase,events);
            if(!snapshot(run.resolve("snapshot-phase-"+phase+".tsv")).equals(plan.snapshots.get(phase)))
                throw new AssertionError("Exported snapshot mismatch");
        }
        long start=Long.parseLong(new String(Files.readAllBytes(run.resolve("start-nanos.txt")),StandardCharsets.UTF_8));
        long finish=Long.parseLong(new String(Files.readAllBytes(run.resolve("phase-2-ready")),StandardCharsets.UTF_8));
        if(finish<=start)throw new AssertionError("Invalid timing interval");
        long measured=plan.orders.get(2).size()+plan.lines.get(2).size();
        double milliseconds=(finish-start)/1e6,rate=measured*1e9/(finish-start);
        String row=String.format(Locale.ROOT,"%d,%d,%d,%d,%d,%.6f,%.3f,%d,PASS",p,repetition,
                plan.orders.get(0).size(),plan.lines.get(0).size(),measured,milliseconds,rate,
                accumulator(job,"result-phase-2"));
        System.out.println("PARALLEL THROUGHPUT RESULT "+row);return row;
    }
    public static void main(String[] args)throws Exception{
        if(args.length<3)throw new IllegalArgumentException("data-directory workload-directory NEW-output-directory [repetitions]");
        Path data=Paths.get(args[0]).toAbsolutePath(),workload=Paths.get(args[1]).toAbsolutePath(),
                output=Paths.get(args[2]).toAbsolutePath();
        int repetitions=args.length>3 ? Integer.parseInt(args[3]) : 5;
        Files.createDirectory(output);Plan plan=load(data,workload);
        List<String> rows=new ArrayList<>();
        rows.add("parallelism,repetition,orders,lineitems,measured_updates,elapsed_ms,observed_updates_per_second,result_updates,status");
        int[][] schedules={{1,2,4},{4,2,1},{2,1,4},{4,1,2},{2,4,1}};
        int selectedParallelism=Integer.parseInt(args[4]);
        for(int r=1;r<=repetitions;r++)for(int p:new int[]{selectedParallelism}){
            rows.add(run(plan,output,p,r));Files.write(output.resolve("results.csv"),rows,StandardCharsets.UTF_8);
        }
        System.out.println("Q4 PHASED PARALLEL EXPERIMENT PASS: "+repetitions+" repetitions at selected parallelism, three SQL snapshots each");
    }
}
