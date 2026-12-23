package org.hkust.mycquirrel;

import java.io.BufferedReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.common.accumulators.LongCounter;
import org.apache.flink.api.common.typeinfo.*;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/** Replay bounded update prefixes, using job completion as the input/result barrier. */
public class Q4ReferencePrefixValidation {
    public static class PrefixOrderSource extends Q4ParallelValidation.OrderSource {
        private final String workload;
        private final int prefix;
        private volatile boolean running=true;
        private transient LongCounter upserts,deletes;
        public PrefixOrderSource(String initial,String workload,int prefix) {
            super(initial,false); this.workload=workload; this.prefix=prefix;
        }
        @Override public void open(Configuration configuration) {
            super.open(configuration);
            upserts=getRuntimeContext().getLongCounter("update-order-upserts");
            deletes=getRuntimeContext().getLongCounter("update-order-deletes");
        }
        @Override public void run(SourceContext<Update<Order>> context) throws Exception {
            super.run(context);
            try (BufferedReader reader=Files.newBufferedReader(Paths.get(workload),StandardCharsets.UTF_8)) {
                String header=reader.readLine();
                if (header==null || !header.startsWith("phase\trelation\toperation\t"))
                    throw new IllegalArgumentException("Invalid workload header");
                for (int i=1;running && i<=prefix;i++) {
                    String row=reader.readLine();
                    if (row==null) throw new IllegalArgumentException("Workload shorter than requested prefix");
                    String[] f=row.split("\t",-1);
                    if (f.length!=9) throw new IllegalArgumentException("Invalid workload row");
                    if (!"orders".equals(f[1])) continue;
                    Update.Operation operation=Update.Operation.valueOf(f[2]);
                    context.collect(new Update<Order>(operation,
                            new Order(Integer.parseInt(f[3]),f[5],f[6])));
                    if (operation==Update.Operation.INSERT) upserts.add(1); else deletes.add(1);
                }
            }
        }
        @Override public void cancel() {running=false; super.cancel();}
    }
    public static class PrefixLineSource extends Q4ParallelValidation.LineSource {
        private final String workload;
        private final int prefix;
        private volatile boolean running=true;
        private transient LongCounter upserts,deletes;
        public PrefixLineSource(String initial,String workload,int prefix) {
            super(initial,false); this.workload=workload; this.prefix=prefix;
        }
        @Override public void open(Configuration configuration) {
            super.open(configuration);
            upserts=getRuntimeContext().getLongCounter("update-line-upserts");
            deletes=getRuntimeContext().getLongCounter("update-line-deletes");
        }
        @Override public void run(SourceContext<Update<Lineitem>> context) throws Exception {
            super.run(context);
            try (BufferedReader reader=Files.newBufferedReader(Paths.get(workload),StandardCharsets.UTF_8)) {
                String header=reader.readLine();
                if (header==null || !header.startsWith("phase\trelation\toperation\t"))
                    throw new IllegalArgumentException("Invalid workload header");
                for (int i=1;running && i<=prefix;i++) {
                    String row=reader.readLine();
                    if (row==null) throw new IllegalArgumentException("Workload shorter than requested prefix");
                    String[] f=row.split("\t",-1);
                    if (f.length!=9) throw new IllegalArgumentException("Invalid workload row");
                    if (!"lineitem".equals(f[1])) continue;
                    Update.Operation operation=Update.Operation.valueOf(f[2]);
                    context.collect(new Update<Lineitem>(operation,
                            new Lineitem(Integer.parseInt(f[3]),Integer.parseInt(f[4]),f[7],f[8])));
                    if (operation==Update.Operation.INSERT) upserts.add(1); else deletes.add(1);
                }
            }
        }
        @Override public void cancel() {running=false; super.cancel();}
    }
    private static long accumulatorOrZero(JobExecutionResult job,String name) {
        Long value=job.getAccumulatorResult(name); return value==null?0:value;
    }
    private static long accumulator(JobExecutionResult job,String name) {
        Long value=job.getAccumulatorResult(name);
        if (value==null) throw new AssertionError("Missing accumulator "+name);
        return value;
    }
    private static void check(JobExecutionResult job,String name,long target) {
        if (accumulatorOrZero(job,name)!=target) throw new AssertionError(name+" mismatch");
    }
    private static Map<String,Integer> readSnapshot(Path file) throws Exception {
        Map<String,Integer> result=new TreeMap<>();
        for (String row:Files.readAllLines(file,StandardCharsets.UTF_8)) {
            String[] f=row.split("\t"); result.put(f[0],Integer.parseInt(f[1]));
        }
        return result;
    }
    private static String validate(Path data,Path baseline,Path output,int p,long[] checkpoint,Properties counts)
            throws Exception {
        int prefix=(int)checkpoint[0];
        Path run=output.resolve("p"+p+"-prefix-"+prefix); Files.createDirectory(run);
        Path changelog=run.resolve("changelog.txt");
        StreamExecutionEnvironment env=StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(p);
        String workload=data.resolve("performance-workload.tsv").toString();
        DataStream<Update<Order>> orders=env.addSource(new PrefixOrderSource(
                data.resolve("orders.tbl").toString(),workload,prefix),
                TypeInformation.of(new TypeHint<Update<Order>>() {})).setParallelism(1).name("Order prefix source");
        DataStream<Update<Lineitem>> lines=env.addSource(new PrefixLineSource(
                data.resolve("lineitem.tbl").toString(),workload,prefix),
                TypeInformation.of(new TypeHint<Update<Lineitem>>() {})).setParallelism(1).name("Lineitem prefix source");
        Q4CquirrelReferencePipeline.build(orders,lines)
                .addSink(new Q4ParallelValidation.ChangelogFileSink(changelog.toString()))
                .setParallelism(1).name("Prefix changelog file");
        Files.write(run.resolve("execution-plan.json"),env.getExecutionPlan().getBytes(StandardCharsets.UTF_8));
        JobExecutionResult job=env.execute("Q4 parallel prefix validation p="+p+" N="+prefix);
        check(job,"orders-inserts",Long.parseLong(counts.getProperty("orders")));
        check(job,"lineitems-inserts",Long.parseLong(counts.getProperty("lineitems")));
        check(job,"orders-deletes",0); check(job,"lineitems-deletes",0);
        check(job,"update-order-upserts",checkpoint[1]); check(job,"update-order-deletes",checkpoint[2]);
        check(job,"update-line-upserts",checkpoint[3]); check(job,"update-line-deletes",checkpoint[4]);
        check(job,"reference-leaf-subtasks",p);
        check(job,"reference-root-subtasks",p);
        check(job,"reference-distinct-subtasks",p);
        check(job,"reference-order-updates",Long.parseLong(counts.getProperty("orders"))+checkpoint[1]+checkpoint[2]);
        check(job,"reference-line-updates",Long.parseLong(counts.getProperty("lineitems"))+checkpoint[3]+checkpoint[4]);
        check(job,"reference-status-updates",accumulatorOrZero(job,"reference-set-alive")+accumulatorOrZero(job,"reference-set-on-hold"));
        check(job,"reference-distinct-inputs",accumulatorOrZero(job,"reference-join-additions")+accumulatorOrZero(job,"reference-join-removals"));
        long updates=checkpoint[1]+checkpoint[2]+checkpoint[3]+checkpoint[4];
        if (updates!=prefix) throw new AssertionError("Input prefix count mismatch");
        Map<String,Integer> actual=new TreeMap<>(); long outputCount=0;
        try (BufferedReader reader=Files.newBufferedReader(changelog,StandardCharsets.UTF_8)) {
            String row;
            while ((row=reader.readLine())!=null) {
                String[] f=row.split(" -> "); int count=Integer.parseInt(f[1]);
                if (count<0) throw new AssertionError("Negative priority count");
                if (count==0) actual.remove(f[0]); else actual.put(f[0],count);
                outputCount++;
            }
        }
        check(job,"result-updates",outputCount);
        Map<String,Integer> sql=readSnapshot(baseline.resolve("expected-"+prefix+".tsv"));
        if (!actual.equals(sql)) throw new AssertionError("p="+p+" N="+prefix+" SQL="+sql+" Flink="+actual);
        List<String> rows=new ArrayList<>(); int total=0;
        for (Map.Entry<String,Integer> row:actual.entrySet()) {
            rows.add(row.getKey()+"\t"+row.getValue()); total+=row.getValue();
        }
        Files.write(run.resolve("snapshot.tsv"),rows,StandardCharsets.UTF_8);
        System.out.println("REFERENCE PREFIX Q4 PASS: p="+p+", N="+prefix+", result="+actual);
        return p+","+prefix+","+checkpoint[1]+","+checkpoint[2]+","+checkpoint[3]+","+checkpoint[4]
                +","+outputCount+","+total+",PASS";
    }
    public static void main(String[] args) throws Exception {
        Path data=Paths.get(args.length>0 ? args[0] : "data/tpch-sf001").toAbsolutePath();
        Path baseline=Paths.get(args.length>1 ? args[1] : "data/q4-prefix-sql-20261008").toAbsolutePath();
        Path output=Paths.get(args.length>2 ? args[2] : "data/q4-prefix-validation-20261008").toAbsolutePath();
        Files.createDirectory(output);
        Properties counts=new Properties();
        try (BufferedReader reader=Files.newBufferedReader(data.resolve("baseline-counts.properties"),StandardCharsets.UTF_8)) {
            counts.load(reader);
        }
        List<long[]> checkpoints=new ArrayList<>();
        List<String> manifest=Files.readAllLines(baseline.resolve("checkpoints.tsv"),StandardCharsets.UTF_8);
        for (int i=1;i<manifest.size();i++) {
            String[] row=manifest.get(i).split("\t"); long[] fields=new long[row.length];
            for (int j=0;j<row.length;j++) fields[j]=Long.parseLong(row[j]);
            checkpoints.add(fields);
        }
        List<String> summary=new ArrayList<>();
        summary.add("parallelism,prefix,order_upserts,order_deletes,line_upserts,line_deletes,result_updates,counted_orders,status");
        for (int p:new int[]{1,2,4}) for (long[] checkpoint:checkpoints) {
            summary.add(validate(data,baseline,output,p,checkpoint,counts));
            Files.write(output.resolve("summary.csv"),summary,StandardCharsets.UTF_8);
        }
        System.out.println("Q4 REFERENCE PREFIX VALIDATION PASS: "+checkpoints.size()+" prefixes x 3 parallelisms");
        System.out.println("No static shared-state coordination; job completion aligns database prefixes.");
    }
}
