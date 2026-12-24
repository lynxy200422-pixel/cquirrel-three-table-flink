package org.hkust.mycquirrel;

import java.io.BufferedReader;
import java.io.Serializable;
import java.lang.management.ManagementFactory;
import java.nio.file.*;
import java.util.*;
import java.util.function.IntFunction;
import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.common.typeinfo.*;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;
import org.apache.flink.util.Collector;
import org.hkust.mycquirrel.Q4ThreeTablePipeline.*;

public final class Q4ThreeTableCpuExperiment {
    static final Map<String,long[]> gcStart=new java.util.concurrent.ConcurrentHashMap<>();
    static long[] gc(){
        long[] result=new long[2];
        for(java.lang.management.GarbageCollectorMXBean bean:ManagementFactory.getGarbageCollectorMXBeans()){
            result[0]+=Math.max(0,bean.getCollectionCount());
            result[1]+=Math.max(0,bean.getCollectionTime());
        }
        return result;
    }
    static final class DiagnosticSink extends Q4ParallelThroughputExperiment.PhaseSink {
        final int p; final String dir;
        private transient int ends;
        DiagnosticSink(int p,String dir,List<Map<String,Integer>> expected){super(p,dir,expected);this.p=p;this.dir=dir;}
        @Override public void invoke(String row,Context context)throws Exception{
            if(row.startsWith("@B\t2\t") && ++ends==p*5){
                long[] start=gcStart.get(dir), end=gc();
                Files.write(Paths.get(dir,"gc.csv"),Arrays.asList("collections,collection_ms",
                        (end[0]-start[0])+","+(end[1]-start[1])));
            }
            super.invoke(row,context);
        }
    }
    static final Update.Operation INSERT=Update.Operation.INSERT;
    static final class Plan {
        final List<List<Update<Customer>>> customers=phases();
        final List<List<Update<CustomerOrder>>> orders=phases();
        final List<List<Update<Lineitem>>> lines=phases();
        Path initial;
        final int[] initialCounts=new int[3];
        final List<Map<String,Integer>> snapshots=new ArrayList<>();
        static <T> List<List<T>> phases(){
            return Arrays.asList(new ArrayList<>(),new ArrayList<>(),new ArrayList<>());
        }
        void add(int phase,String kind,Update.Operation op,String[] f){
            switch(kind){
                case "C": customers.get(phase).add(new Update<>(op,new Customer(key(f[0]),f[1]))); break;
                case "O": orders.get(phase).add(new Update<>(op,new CustomerOrder(key(f[1]),
                        new Order(key(f[0]),f[2],f[3])))); break;
                case "L": lines.get(phase).add(new Update<>(op,new Lineitem(key(f[0]),Integer.parseInt(f[1]),f[2],f[3]))); break;
                default: throw new IllegalArgumentException(kind);
            }
        }
        static int key(String s){
            int n=Integer.parseInt(s);
            if(n<1)throw new IllegalArgumentException("Reserved key "+n);
            return n;
        }
        static Plan load(Path input)throws Exception{
            Plan plan=new Plan();
            List<String> points=Files.readAllLines(input.resolve("points.txt"));
            if(points.size()!=3 || !points.get(0).equals("0"))throw new IllegalArgumentException("Need three phase snapshots");
            int warm=Integer.parseInt(points.get(1)), total=Integer.parseInt(points.get(2));
            for(String point:points)plan.snapshots.add(Q4ReferenceExperiment.snapshot(input.resolve("expected-"+point+".tsv")));
            plan.initial=input.toAbsolutePath();
            String[] files={"customer.tsv","orders.tsv","lineitem.tsv"};
            for(int i=0;i<files.length;i++)try(java.util.stream.Stream<String> rows=Files.lines(input.resolve(files[i]))){
                plan.initialCounts[i]=Math.toIntExact(rows.count());
            }
            int n=0;
            for(String s:Files.readAllLines(input.resolve("updates.tsv"))){
                String[] f=s.split("\t");
                plan.add(n++<warm?1:2,f[0],Update.Operation.valueOf(f[1]),Arrays.copyOfRange(f,2,f.length));
            }
            if(n!=total)throw new AssertionError("Workload length mismatch");
            return plan;
        }
    }
    interface Parser<T> extends Serializable { T parse(String line); }
    static Update<Customer> customer(String line){
        String[] f=line.split("\\t");
        return new Update<>(Update.Operation.valueOf(f[0]),new Customer(Plan.key(f[1]),f[2]));
    }
    static Update<CustomerOrder> order(String line){
        String[] f=line.split("\\t");
        return new Update<>(INSERT,new CustomerOrder(Plan.key(f[1]),new Order(Plan.key(f[0]),f[2],f[3])));
    }
    static Update<Lineitem> line(String row){
        String[] f=row.split("\\t");
        return new Update<>(INSERT,new Lineitem(Plan.key(f[0]),Integer.parseInt(f[1]),f[2],f[3]));
    }
    static final class Source<T> extends RichSourceFunction<T> {
        final List<List<T>> phases, markers;
        final String dir, name, initial;
        final Parser<T> parser;
        volatile boolean active=true;
        Source(List<List<T>> phases,String name,String dir,Path initial,Parser<T> parser,IntFunction<List<T>> create){
            this.phases=phases;this.name=name;this.dir=dir;this.initial=initial.toString();this.parser=parser;
            markers=Arrays.asList(create.apply(0),create.apply(1),create.apply(2));
        }
        @Override public void run(SourceContext<T> ctx)throws Exception{
            for(int phase=0;phase<3 && active;phase++){
                if(phase==2){
                    gcStart.computeIfAbsent(dir,ignored->gc());
                    Q4ParallelThroughputExperiment.startMeasured(Paths.get(dir));
                }
                int count=0;
                if(phase==0)try(BufferedReader reader=Files.newBufferedReader(Paths.get(initial))){
                    String row;
                    while(active && (row=reader.readLine())!=null){ctx.collect(parser.parse(row));count++;}
                }
                for(T e:phases.get(phase)){
                    if(!active)return;
                    ctx.collect(e);count++;
                }
                getRuntimeContext().getLongCounter(name+phase).add(count);
                for(T e:markers.get(phase))ctx.collect(e);
                Q4ParallelThroughputExperiment.waitFor(Paths.get(dir,"phase-"+phase+"-ready"));
            }
        }
        @Override public void cancel(){active=false;}
    }
    static final class Route extends Q4ThreeTablePipeline.OrderRouting {
        final int[] keys; final String dir;
        transient int phase;
        Route(int[] keys,String dir){this.keys=keys;this.dir=dir;}
        @Override public void open(Configuration c)throws Exception{
            super.open(c);Q4ReferenceExperiment.cpuAudit(dir,"route",getRuntimeContext().getIndexOfThisSubtask());
        }
        @Override public void processElement(Update<CustomerOrder> e,Context c,Collector<Update<CustomerOrder>> out)throws Exception{
            if(c.getCurrentKey()<0){
                for(int target:keys)out.collect(new Update<>(INSERT,new CustomerOrder(target,
                    new Order(c.getCurrentKey(),"@END",e.getData().order.getOrderDate()))));
                phase++;
            }else {
                if(phase==2)getRuntimeContext().getLongCounter("route-"+getRuntimeContext().getIndexOfThisSubtask()).add(1);
                super.processElement(e,c,out);
            }
        }
    }
    static final class Leaf extends Q4ThreeTablePipeline.CustomerLeaf {
        final String dir;
        transient int phase;
        Leaf(String dir){this.dir=dir;}
        @Override public void open(Configuration c)throws Exception{
            super.open(c);Q4ReferenceExperiment.cpuAudit(dir,"customer",getRuntimeContext().getIndexOfThisSubtask());
        }
        @Override public void processElement(Update<Customer> e,Context c,Collector<CustomerStatus> out)throws Exception{
            if(c.getCurrentKey()<0){
                CustomerStatus marker=new CustomerStatus(c.getCurrentKey(),false);
                marker.phase=Integer.parseInt(e.getData().segment);
                out.collect(marker);phase++;
            }else {
                if(phase==2)getRuntimeContext().getLongCounter("customer-"+getRuntimeContext().getIndexOfThisSubtask()).add(1);
                super.processElement(e,c,out);
            }
        }
    }
    static final class Middle extends Q4ThreeTablePipeline.OrdersMiddle {
        final int[] keys; final String dir;
        transient int phase,index;
        transient boolean customer;
        transient Set<Integer> routed;
        Middle(int[] keys,String dir){this.keys=keys;this.dir=dir;}
        @Override public void open(Configuration c)throws Exception{
            super.open(c);index=getRuntimeContext().getIndexOfThisSubtask();
            routed=new HashSet<>();Q4ReferenceExperiment.cpuAudit(dir,"orders",index);
        }
        void complete(Collector<Q4OrderStatus> out){
            if(customer && routed.size()==keys.length){
                for(int key:keys)out.collect(new Q4OrderStatus(Q4OrderStatus.Status.SET_ALIVE,
                        new Order(key,"@END","B:"+phase+":"+index)));
                customer=false;routed.clear();phase++;
            }
        }
        @Override public void processElement1(CustomerStatus e,Context c,Collector<Q4OrderStatus> out)throws Exception{
            if(e.key<0){
                if(customer || e.phase!=phase)throw new AssertionError("Customer barrier mismatch");
                customer=true;complete(out);
            }else {
                if(phase==2)getRuntimeContext().getLongCounter("middle-status-"+index).add(1);
                super.processElement1(e,c,out);
            }
        }
        @Override public void processElement2(Update<CustomerOrder> e,Context c,Collector<Q4OrderStatus> out)throws Exception{
            if(c.getCurrentKey()<0){
                Order marker=e.getData().order;
                if(Integer.parseInt(marker.getOrderDate())!=phase || !routed.add(marker.getOrderKey()))
                    throw new AssertionError("Route barrier mismatch");
                complete(out);
            }else {
                if(phase==2)getRuntimeContext().getLongCounter("middle-orders-"+index).add(1);
                super.processElement2(e,c,out);
            }
        }
    }
    static boolean fullScan=false;
    static String run(Plan plan,Path output,int p,int round,String affinity,int cpus,boolean diagnostic)throws Exception{
        Path run=Files.createDirectory(output.resolve("r"+round+(diagnostic?"-c"+cpus:"")+"-p"+p));
        String dir=run.toString();
        int[] keys=Q4ReferenceExperiment.routing(p);
        StreamExecutionEnvironment env=StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(p);env.setMaxParallelism(Q4ReferenceExperiment.MAX);env.setBufferTimeout(0);
        DataStream<Update<Customer>> customers=env.addSource(new Source<>(plan.customers,"C",dir,plan.initial.resolve("customer.tsv"),Q4ThreeTableCpuExperiment::customer,phase->{
            List<Update<Customer>> m=new ArrayList<>();
            for(int key:keys)m.add(new Update<>(INSERT,new Customer(key,Integer.toString(phase))));
            return m;
        }),TypeInformation.of(new TypeHint<Update<Customer>>(){})).setParallelism(1);
        DataStream<Update<CustomerOrder>> orders=env.addSource(new Source<>(plan.orders,"O",dir,plan.initial.resolve("orders.tsv"),Q4ThreeTableCpuExperiment::order,phase->{
            List<Update<CustomerOrder>> m=new ArrayList<>();
            for(int key:keys)m.add(new Update<>(INSERT,new CustomerOrder(key,new Order(key,"@END",Integer.toString(phase)))));
            return m;
        }),TypeInformation.of(new TypeHint<Update<CustomerOrder>>(){})).setParallelism(1);
        DataStream<Update<Lineitem>> lines=env.addSource(new Source<>(plan.lines,"L",dir,plan.initial.resolve("lineitem.tsv"),Q4ThreeTableCpuExperiment::line,phase->{
            List<Update<Lineitem>> m=new ArrayList<>();
            for(int key:keys)m.add(new Update<>(INSERT,new Lineitem(key,phase,"@END","")));
            return m;
        }),TypeInformation.of(new TypeHint<Update<Lineitem>>(){})).setParallelism(1);
        DataStream<String> result;
        if(fullScan){
            if(p!=1)throw new IllegalArgumentException("Full scan is single-worker");
            result=customers.map(Q4ThreeTableFullScan.Event::c)
                .union(orders.map(Q4ThreeTableFullScan.Event::o),lines.map(Q4ThreeTableFullScan.Event::l))
                .keyBy(e->0).process(new Q4ThreeTableFullScan());
            result.addSink(new Q4ParallelThroughputExperiment.PhaseSink(1,dir,plan.snapshots)).setParallelism(1);
        }else{
        DataStream<Update<CustomerOrder>> routed=orders.keyBy(e->e.getData().order.getOrderKey()).process(new Route(keys,dir));
        result=customers.keyBy(e->e.getData().key).process(new Leaf(dir))
                .connect(routed).keyBy(e->e.key,e->e.getData().customerKey).process(new Middle(keys,dir))
                .connect(lines).keyBy(e->e.getOrder().getOrderKey(),e->e.getData().getOrderKey())
                .process(new Q4ReferenceExperiment.BarrierRoot(p,dir))
                .keyBy(e->e.getOrder().getPriority()).process(new Q4ReferenceExperiment.BarrierDistinct(dir))
;
        result.addSink(diagnostic?new DiagnosticSink(p,dir,plan.snapshots):new Q4ParallelThroughputExperiment.PhaseSink(p,dir,plan.snapshots)).setParallelism(1);
        }
        long launch=System.nanoTime();
        JobExecutionResult job=env.execute("Three-table Q4 p="+p+" r="+round);
        long wall=System.nanoTime()-launch;
        Q4ReferenceExperiment.check(job,"verified-phases",3);
        for(int n=0;n<3;n++){
            Q4ReferenceExperiment.check(job,"C"+n,n==0?plan.initialCounts[0]:plan.customers.get(n).size());
            Q4ReferenceExperiment.check(job,"O"+n,n==0?plan.initialCounts[1]:plan.orders.get(n).size());
            Q4ReferenceExperiment.check(job,"L"+n,n==0?plan.initialCounts[2]:plan.lines.get(n).size());
        }
        if(fullScan)Q4ReferenceExperiment.check(job,"full-scans",1+plan.customers.get(1).size()+plan.orders.get(1).size()+plan.lines.get(1).size()+plan.customers.get(2).size()+plan.orders.get(2).size()+plan.lines.get(2).size());
        if(!fullScan)for(String op:Arrays.asList("route","customer","orders","root","distinct"))
            for(int i=0;i<p;i++)if(!Q4ReferenceCpuExperiment.allowed(run.resolve("cpu-"+op+"-"+i+".txt")).equals(affinity))
                throw new AssertionError("Worker affinity mismatch");
        if(diagnostic){
            List<String> counters=new ArrayList<>();
            counters.add("counter,count");
            for(String name:new TreeSet<>(job.getAllAccumulatorResults().keySet()))
                if(name.startsWith("route-")||name.startsWith("customer-")||name.startsWith("middle-")||name.startsWith("root-lines-"))
                    counters.add(name+","+job.getAccumulatorResult(name));
            Files.write(run.resolve("partition-inputs.csv"),counters);
        }
        gcStart.remove(dir);
        long start=Long.parseLong(new String(Files.readAllBytes(run.resolve("start-nanos.txt"))).trim());
        long finish=Long.parseLong(new String(Files.readAllBytes(run.resolve("phase-2-ready"))).trim());
        int updates=plan.customers.get(2).size()+plan.orders.get(2).size()+plan.lines.get(2).size();
        if(finish<=start)throw new AssertionError("Invalid timing");
        return p+","+round+","+updates+","+(finish-start)+","+(updates*1e9/(finish-start))+","+wall;
    }
    public static void main(String[] args)throws Exception{
        Plan plan=Plan.load(Paths.get(args[0]));
        Path output=Files.createDirectory(Paths.get(args[1]).toAbsolutePath());
        int rounds=Integer.parseInt(args[2]);
        int startRound=args.length>3?Integer.parseInt(args[3]):1;
        boolean diagnostic=args.length>4 && args[4].equals("diagnostic");
        Integer only=args.length>4 && !diagnostic?Integer.valueOf(args[4]):null;
        String original=Q4ReferenceCpuExperiment.allowed(Paths.get("/proc/self/status"));
        String pid=ManagementFactory.getRuntimeMXBean().getName().split("@")[0];
        int[][] schedules={{1,2,4},{4,2,1},{2,1,4},{4,1,2},{2,4,1}};
        if (only != null) {
            if (only < 1 || only > 128) {
                throw new IllegalArgumentException("Parallelism must be 1..128");
            }
            schedules = new int[][]{{only}};
        }
        Path csv=output.resolve("results.csv");
        Files.write(csv,Collections.singletonList((diagnostic?"logical_cpus,parallelism":"logical_cpus")+",round,updates,elapsed_ns,updates_per_second,job_wall_ns"));
        try{
            if(diagnostic){
                int[][] settings={{4,4},{2,4},{4,2},{1,4},{4,1},{2,2},{1,1}};
                for(int r=1;r<=rounds;r++)for(int k=0;k<settings.length;k++){
                    int[] setting=settings[(k+r-1)%settings.length];
                    int c=setting[0],p=setting[1];
                    String mask=c==1?"0":"0-"+(c-1);
                    Q4ReferenceCpuExperiment.bind(mask,pid,output.resolve("bind-r"+r+"-c"+c+"-p"+p+".log"));
                    String row=c+","+run(plan,output,p,r,mask,c,true);
                    Files.write(csv,Collections.singletonList(row),StandardOpenOption.APPEND);
                    System.out.println("PASS "+row);
                }
            }else for(int r=startRound;r<startRound+rounds;r++)for(int p:schedules[(r-1)%schedules.length]){
                if(only!=null && p!=only)continue;
                String cpus=p==1?"0":"0-"+(p-1);
                Q4ReferenceCpuExperiment.bind(cpus,pid,output.resolve("bind-r"+r+"-p"+p+".log"));
                String row=run(plan,output,p,r,cpus,p,false);
                Files.write(csv,Collections.singletonList(row),StandardOpenOption.APPEND);
                System.out.println("PASS "+row);
            }
        }finally{
            Q4ReferenceCpuExperiment.bind(original,pid,output.resolve("restore.log"));
        }
    }
}
