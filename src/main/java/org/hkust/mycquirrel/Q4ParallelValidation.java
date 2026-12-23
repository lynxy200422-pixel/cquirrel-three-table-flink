package org.hkust.mycquirrel;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.common.accumulators.LongCounter;
import org.apache.flink.api.common.typeinfo.*;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;

/** Parallel local validation with file outputs and Flink accumulators; no static shared state. */
public class Q4ParallelValidation {
    public static class OrderSource extends RichSourceFunction<Update<Order>> {
        private final String file;
        private final boolean deleting;
        private volatile boolean running=true;
        private transient LongCounter inserts, deletes;
        public OrderSource(String file,boolean deleting) {this.file=file; this.deleting=deleting;}
        @Override public void open(Configuration configuration) {
            inserts=getRuntimeContext().getLongCounter("orders-inserts");
            deletes=getRuntimeContext().getLongCounter("orders-deletes");
        }
        private void scan(SourceContext<Update<Order>> context,boolean delete) throws Exception {
            try (BufferedReader reader=Files.newBufferedReader(Paths.get(file),StandardCharsets.UTF_8)) {
                String row;
                while (running && (row=reader.readLine())!=null) {
                    String[] fields=row.split("\\|",-1);
                    if (fields.length!=10 || !fields[9].isEmpty()) throw new IllegalArgumentException("Invalid order row");
                    int key=Integer.parseInt(fields[0]);
                    if (delete && key%17!=0) continue;
                    context.collect(new Update<Order>(delete ? Update.Operation.DELETE : Update.Operation.INSERT,
                            new Order(key,fields[5],fields[4])));
                    if (delete) deletes.add(1); else inserts.add(1);
                }
            }
        }
        @Override public void run(SourceContext<Update<Order>> context) throws Exception {
            scan(context,false); if (running && deleting) scan(context,true);
        }
        @Override public void cancel() {running=false;}
    }
    public static class LineSource extends RichSourceFunction<Update<Lineitem>> {
        private final String file;
        private final boolean deleting;
        private volatile boolean running=true;
        private transient LongCounter inserts,deletes;
        public LineSource(String file,boolean deleting) {this.file=file; this.deleting=deleting;}
        @Override public void open(Configuration configuration) {
            inserts=getRuntimeContext().getLongCounter("lineitems-inserts");
            deletes=getRuntimeContext().getLongCounter("lineitems-deletes");
        }
        private void scan(SourceContext<Update<Lineitem>> context,boolean delete) throws Exception {
            try (BufferedReader reader=Files.newBufferedReader(Paths.get(file),StandardCharsets.UTF_8)) {
                String row;
                while (running && (row=reader.readLine())!=null) {
                    String[] fields=row.split("\\|",-1);
                    if (fields.length!=17 || !fields[16].isEmpty()) throw new IllegalArgumentException("Invalid lineitem row");
                    int key=Integer.parseInt(fields[0]);
                    if (delete && key%19!=0) continue;
                    context.collect(new Update<Lineitem>(delete ? Update.Operation.DELETE : Update.Operation.INSERT,
                            new Lineitem(key,Integer.parseInt(fields[3]),fields[11],fields[12])));
                    if (delete) deletes.add(1); else inserts.add(1);
                }
            }
        }
        @Override public void run(SourceContext<Update<Lineitem>> context) throws Exception {
            scan(context,false); if (running && deleting) scan(context,true);
        }
        @Override public void cancel() {running=false;}
    }
    public static class AuditedMembership extends Q4MembershipFunction {
        private final int expectedParallelism;
        private final String directory;
        public AuditedMembership(int expectedParallelism,String directory) {
            this.expectedParallelism=expectedParallelism; this.directory=directory;
        }
        @Override public void open(Configuration configuration) throws Exception {
            super.open(configuration);
            int parallelism=getRuntimeContext().getNumberOfParallelSubtasks();
            if (parallelism!=expectedParallelism) throw new IllegalStateException("Unexpected membership parallelism");
            getRuntimeContext().getLongCounter("membership-subtasks").add(1);
            int index=getRuntimeContext().getIndexOfThisSubtask();
            String audit="subtask\tparallelism\ttask\tthread\n"+index+"\t"+parallelism+"\t"
                    +getRuntimeContext().getTaskNameWithSubtasks()+"\t"+Thread.currentThread().getName()+"\n";
            Files.write(Paths.get(directory,"worker-"+index+".tsv"),audit.getBytes(StandardCharsets.UTF_8));
        }
    }
    public static class ChangelogFileSink extends RichSinkFunction<String> {
        private final String file;
        private transient BufferedWriter writer;
        private transient LongCounter outputs;
        public ChangelogFileSink(String file) {this.file=file;}
        @Override public void open(Configuration configuration) throws Exception {
            if (getRuntimeContext().getNumberOfParallelSubtasks()!=1)
                throw new IllegalStateException("Validation file sink must have parallelism one");
            outputs=getRuntimeContext().getLongCounter("result-updates");
            writer=Files.newBufferedWriter(Paths.get(file),StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE_NEW,StandardOpenOption.WRITE);
        }
        @Override public void invoke(String value,Context context) throws Exception {
            writer.write(value); writer.newLine(); outputs.add(1);
        }
        @Override public void close() throws Exception {if (writer!=null) writer.close();}
    }
    private static Map<String,Integer> expected(Path file) throws Exception {
        Map<String,Integer> result=new TreeMap<>();
        for (String row:Files.readAllLines(file,StandardCharsets.UTF_8)) {
            String[] fields=row.split("\t"); result.put(fields[0],Integer.parseInt(fields[1]));
        }
        return result;
    }
    private static long accumulator(JobExecutionResult job,String name) {
        Long value=job.getAccumulatorResult(name);
        if (value==null) throw new AssertionError("Missing accumulator "+name);
        return value;
    }
    private static void checkCount(JobExecutionResult job,String name,long expected) {
        long actual=accumulator(job,name);
        if (actual!=expected) throw new AssertionError(name+": expected="+expected+", actual="+actual);
    }
    private static String validate(Path data,Path output,int parallelism,boolean deleting,Properties counts)
            throws Exception {
        String phase=deleting ? "delete" : "insert";
        Path run=output.resolve("p"+parallelism+"-"+phase);
        Files.createDirectory(run);
        Path changes=run.resolve("changelog.txt");
        StreamExecutionEnvironment env=StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(parallelism);
        DataStream<Update<Order>> orders=env.addSource(new OrderSource(
                data.resolve("orders.tbl").toString(),deleting),
                TypeInformation.of(new TypeHint<Update<Order>>() {})).setParallelism(1).name("Orders file source");
        DataStream<Update<Lineitem>> lines=env.addSource(new LineSource(
                data.resolve("lineitem.tbl").toString(),deleting),
                TypeInformation.of(new TypeHint<Update<Lineitem>>() {})).setParallelism(1).name("Lineitems file source");
        Q4Pipeline.build(orders,lines,new AuditedMembership(parallelism,run.toString()))
                .addSink(new ChangelogFileSink(changes.toString())).setParallelism(1).name("Validation changelog file");
        Files.write(run.resolve("execution-plan.json"),env.getExecutionPlan().getBytes(StandardCharsets.UTF_8));
        JobExecutionResult job=env.execute("Q4 local parallel correctness p="+parallelism+" "+phase);
        checkCount(job,"orders-inserts",Long.parseLong(counts.getProperty("orders")));
        checkCount(job,"lineitems-inserts",Long.parseLong(counts.getProperty("lineitems")));
        checkCount(job,"orders-deletes",deleting ? Long.parseLong(counts.getProperty("order_deletes")) : 0);
        checkCount(job,"lineitems-deletes",deleting ? Long.parseLong(counts.getProperty("lineitem_deletes")) : 0);
        checkCount(job,"membership-subtasks",parallelism);
        Map<String,Integer> actual=new TreeMap<>(); long seen=0;
        try (BufferedReader reader=Files.newBufferedReader(changes,StandardCharsets.UTF_8)) {
            String row; while ((row=reader.readLine())!=null) {
                String[] fields=row.split(" -> "); int count=Integer.parseInt(fields[1]);
                if (count<0) throw new AssertionError("Negative count: "+row);
                if (count==0) actual.remove(fields[0]); else actual.put(fields[0],count);
                seen++;
            }
        }
        checkCount(job,"result-updates",seen);
        if (!actual.equals(expected(data.resolve("expected-"+phase+".tsv"))))
            throw new AssertionError("p="+parallelism+" "+phase+" SQL mismatch: "+actual);
        List<String> snapshot=new ArrayList<>();
        for (Map.Entry<String,Integer> row:actual.entrySet()) snapshot.add(row.getKey()+"\t"+row.getValue());
        Files.write(run.resolve("snapshot.tsv"),snapshot,StandardCharsets.UTF_8);
        System.out.println("PARALLEL Q4 PASS: p="+parallelism+", phase="+phase
                +", membership subtasks="+parallelism+", output updates="+seen+", result="+actual);
        return parallelism+","+phase+","+accumulator(job,"orders-inserts")+","
                +accumulator(job,"lineitems-inserts")+","+accumulator(job,"orders-deletes")+","
                +accumulator(job,"lineitems-deletes")+","+parallelism+","+seen+",PASS";
    }
    public static void main(String[] args) throws Exception {
        Path data=Paths.get(args.length>0 ? args[0] : "data/tpch-sf001").toAbsolutePath();
        Path output=Paths.get(args.length>1 ? args[1] : "data/parallel-validation-20261008").toAbsolutePath();
        // A new output directory prevents mixing results with previous jobs.
        Files.createDirectory(output);
        Properties counts=new Properties();
        try (BufferedReader reader=Files.newBufferedReader(data.resolve("baseline-counts.properties"),StandardCharsets.UTF_8)) {
            counts.load(reader);
        }
        List<String> summary=new ArrayList<>();
        summary.add("parallelism,phase,order_inserts,lineitem_inserts,order_deletes,lineitem_deletes,membership_subtasks,result_updates,status");
        for (int parallelism:new int[]{1,2,4}) {
            for (boolean deleting:new boolean[]{false,true}) {
                summary.add(validate(data,output,parallelism,deleting,counts));
                Files.write(output.resolve("summary.csv"),summary,StandardCharsets.UTF_8);
            }
        }
        System.out.println("Q4 PARALLEL VALIDATION PASS: six jobs match independent SQL at parallelism 1,2,4");
        System.out.println("Outputs: "+output);
    }
}
