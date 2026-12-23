package org.hkust.mycquirrel;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.flink.api.common.state.*;
import org.apache.flink.api.common.typeinfo.*;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.util.Collector;

/** Local single-parallelism experiment, not a production load generator or TPC-H benchmark. */
public class Q4PerformanceExperiment {
    private static volatile int PHASE;
    private static volatile CountDownLatch PRELOAD;
    private static volatile CountDownLatch OUTPUTS;
    private static final Semaphore ACK = new Semaphore(0);
    private static final Map<String,Integer> SNAPSHOT = new ConcurrentHashMap<>();
    private static final List<String> CHANGES = Collections.synchronizedList(new ArrayList<String>());
    private static final AtomicLong OPERATOR_NANOS = new AtomicLong();
    private static volatile long ELAPSED_NANOS;
    private static Plan CURRENT;

    public static class Event implements Serializable {
        public Update<Order> order;
        public Update<Lineitem> lineitem;
        public int phase;
        public boolean lastInitial;
        public Event() {}
        Event(Update<Order> order, Update<Lineitem> lineitem, int phase) {
            this.order=order; this.lineitem=lineitem; this.phase=phase;
        }
    }
    private static class Plan {
        List<Event> initial = new ArrayList<>(), warmup = new ArrayList<>(), measured = new ArrayList<>();
        Map<String,Integer> initialSnapshot, warmupSnapshot, finalSnapshot;
        List<String> warmupChanges = new ArrayList<>(), measuredChanges = new ArrayList<>();
        int orderUpdates, lineUpdates, inserts, deletes;
    }
    static void await(CountDownLatch latch, String name) throws Exception {
        if (!latch.await(120, TimeUnit.SECONDS)) throw new IllegalStateException("Timeout: "+name);
    }
    static void assertSnapshot(Map<String,Integer> expected, String phase) {
        if (!SNAPSHOT.equals(expected)) throw new AssertionError(phase+" snapshot: expected="
                +expected+", actual="+SNAPSHOT);
    }
    static Map<String,List<String>> grouped(List<String> rows) {
        Map<String,List<String>> result = new TreeMap<>();
        for (String row: rows) {
            String priority=row.substring(0,row.indexOf(" -> "));
            result.computeIfAbsent(priority, k -> new ArrayList<>()).add(row);
        }
        return result;
    }
    static void assertChanges(List<String> expected, String phase) {
        if (!grouped(CHANGES).equals(grouped(expected)))
            throw new AssertionError(phase+" per-priority change sequence differs from oracle");
    }

    public static class ExperimentSource implements SourceFunction<Event> {
        private final List<Event> initial, warmup, measured;
        private final int initialOutputs;
        private volatile boolean running=true;
        ExperimentSource(Plan plan, boolean incremental) {
            initial=plan.initial; warmup=plan.warmup; measured=plan.measured;
            initialOutputs=incremental ? plan.initialSnapshot.values().stream()
                    .mapToInt(Integer::intValue).sum() : plan.initialSnapshot.size();
        }
        private void emit(SourceContext<Event> context, List<Event> events) throws Exception {
            for (Event event: events) {
                if (!running) throw new IllegalStateException("Experiment cancelled");
                context.collect(event);
                if (!ACK.tryAcquire(120,TimeUnit.SECONDS))
                    throw new IllegalStateException("Timeout: update acknowledgement");
            }
        }
        @Override public void run(SourceContext<Event> context) throws Exception {
            PHASE=0; OUTPUTS=new CountDownLatch(initialOutputs);
            for (Event event: initial) context.collect(event);
            await(PRELOAD,"initial state"); await(OUTPUTS,"initial results");
            assertSnapshot(CURRENT.initialSnapshot,"initial");
            PHASE=1; CHANGES.clear(); OUTPUTS=new CountDownLatch(CURRENT.warmupChanges.size());
            emit(context,warmup); await(OUTPUTS,"warmup results");
            assertSnapshot(CURRENT.warmupSnapshot,"warmup");
            assertChanges(CURRENT.warmupChanges,"warmup");
            PHASE=2; CHANGES.clear(); OPERATOR_NANOS.set(0);
            OUTPUTS=new CountDownLatch(CURRENT.measuredChanges.size());
            long start=System.nanoTime();
            emit(context,measured); await(OUTPUTS,"measured results");
            ELAPSED_NANOS=System.nanoTime()-start;
            PHASE=3;
            assertSnapshot(CURRENT.finalSnapshot,"measured");
            assertChanges(CURRENT.measuredChanges,"measured");
        }
        @Override public void cancel() {running=false;}
    }
    static void acknowledge() {
        if (PHASE==0) PRELOAD.countDown(); else ACK.release();
    }
    public static class TimedMembership extends Q4MembershipFunction {
        @Override public void processElement1(Update<Order> update, Context context,
                Collector<Update<Order>> out) throws Exception {
            boolean timed=PHASE==2; long start=timed ? System.nanoTime() : 0;
            super.processElement1(update,context,out);
            if (timed) OPERATOR_NANOS.addAndGet(System.nanoTime()-start);
            acknowledge();
        }
        @Override public void processElement2(Update<Lineitem> update, Context context,
                Collector<Update<Order>> out) throws Exception {
            boolean timed=PHASE==2; long start=timed ? System.nanoTime() : 0;
            super.processElement2(update,context,out);
            if (timed) OPERATOR_NANOS.addAndGet(System.nanoTime()-start);
            acknowledge();
        }
    }
    public static class TimedPriorityCounter extends IncrementalPriorityCounter {
        @Override public void processElement(Update<Order> update, Context context,
                Collector<String> out) throws Exception {
            boolean timed=PHASE==2; long start=timed ? System.nanoTime() : 0;
            super.processElement(update,context,out);
            if (timed) OPERATOR_NANOS.addAndGet(System.nanoTime()-start);
        }
    }
    public static class SnapshotSink implements SinkFunction<String> {
        @Override public void invoke(String row, Context context) {
            String[] parts=row.split(" -> "); int count=Integer.parseInt(parts[1]);
            if (count<0) throw new AssertionError("Negative result");
            if (count==0) SNAPSHOT.remove(parts[0]); else SNAPSHOT.put(parts[0],count);
            CHANGES.add(row); OUTPUTS.countDown();
        }
    }

    /** Full recomputation in Flink managed state: scan every Lineitem and Order per update. */
    public static class FullRecompute extends KeyedProcessFunction<String,Event,String> {
        private transient MapState<Integer,Order> orders;
        private transient MapState<String,Lineitem> lines;
        private transient MapState<String,Integer> previous;
        @Override public void open(Configuration parameters) throws Exception {
            orders=getRuntimeContext().getMapState(new MapStateDescriptor<>(
                    "recompute-orders",Integer.class,Order.class));
            lines=getRuntimeContext().getMapState(new MapStateDescriptor<>(
                    "recompute-lines",String.class,Lineitem.class));
            previous=getRuntimeContext().getMapState(new MapStateDescriptor<>(
                    "recompute-result",String.class,Integer.class));
        }
        @Override public void processElement(Event event,Context context,Collector<String> out)
                throws Exception {
            boolean timed=event.phase==2; long start=timed ? System.nanoTime() : 0;
            if (event.order!=null) {
                Order order=event.order.getData();
                if (event.order.getOperation()==Update.Operation.INSERT) orders.put(order.getOrderKey(),order);
                else orders.remove(order.getOrderKey());
            } else {
                Lineitem item=event.lineitem.getData();
                String key=item.getOrderKey()+":"+item.getLineNumber();
                if (event.lineitem.getOperation()==Update.Operation.INSERT) lines.put(key,item);
                else lines.remove(key);
            }
            if (event.phase!=0 || event.lastInitial) {
                Set<Integer> qualifyingKeys=new HashSet<>();
                for (Lineitem item:lines.values()) {
                    if (item.getCommitDate().compareTo(item.getReceiptDate())<0)
                        qualifyingKeys.add(item.getOrderKey());
                }
                Map<String,Integer> result=new TreeMap<>();
                for (Order order:orders.values()) {
                    if (order.getOrderDate().compareTo("1993-07-01")>=0
                            && order.getOrderDate().compareTo("1993-10-01")<0
                            && qualifyingKeys.contains(order.getOrderKey())) {
                        result.put(order.getPriority(),result.getOrDefault(order.getPriority(),0)+1);
                    }
                }
                Map<String,Integer> old=new TreeMap<>();
                for (Map.Entry<String,Integer> entry:previous.entries()) old.put(entry.getKey(),entry.getValue());
                Set<String> groups=new TreeSet<>(old.keySet()); groups.addAll(result.keySet());
                for (String group:groups) {
                    if (!Objects.equals(old.getOrDefault(group,0),result.getOrDefault(group,0)))
                        out.collect(group+" -> "+result.getOrDefault(group,0));
                }
                previous.clear();
                for (Map.Entry<String,Integer> entry:result.entrySet()) previous.put(entry.getKey(),entry.getValue());
            }
            if (timed) OPERATOR_NANOS.addAndGet(System.nanoTime()-start);
            acknowledge();
        }
    }

    private static Map<String,Integer> oracle(Map<Integer,Order> orders,Map<String,Lineitem> lines) {
        Set<Integer> eligible=new HashSet<>();
        for (Order order:orders.values()) if (order.getOrderDate().compareTo("1993-07-01")>=0
                && order.getOrderDate().compareTo("1993-10-01")<0) eligible.add(order.getOrderKey());
        Set<Integer> matched=new HashSet<>();
        for (Lineitem item:lines.values()) if (eligible.contains(item.getOrderKey())
                && item.getCommitDate().compareTo(item.getReceiptDate())<0) matched.add(item.getOrderKey());
        Map<String,Integer> result=new TreeMap<>();
        for (Integer key:matched) {
            String priority=orders.get(key).getPriority();
            result.put(priority,result.getOrDefault(priority,0)+1);
        }
        return result;
    }
    private static void apply(Event event,Map<Integer,Order> orders,Map<String,Lineitem> lines) {
        if (event.order!=null) {
            Order order=event.order.getData();
            if (event.order.getOperation()==Update.Operation.INSERT) orders.put(order.getOrderKey(),order);
            else orders.remove(order.getOrderKey());
        } else {
            Lineitem item=event.lineitem.getData(); String key=item.getOrderKey()+":"+item.getLineNumber();
            if (event.lineitem.getOperation()==Update.Operation.INSERT) lines.put(key,item); else lines.remove(key);
        }
    }
    private static Plan plan(Path directory) throws Exception {
        Plan plan=new Plan();
        Map<Integer,Order> orders=new LinkedHashMap<>(); Map<String,Lineitem> lines=new LinkedHashMap<>();
        try (BufferedReader reader=Files.newBufferedReader(directory.resolve("orders.tbl"),StandardCharsets.UTF_8)) {
            String row; while ((row=reader.readLine())!=null) {
                String[] f=row.split("\\|",-1);
                Order order=new Order(Integer.parseInt(f[0]),f[5],f[4]);
                orders.put(order.getOrderKey(),order);
                plan.initial.add(new Event(new Update<Order>(Update.Operation.INSERT,order),null,0));
            }
        }
        try (BufferedReader reader=Files.newBufferedReader(directory.resolve("lineitem.tbl"),StandardCharsets.UTF_8)) {
            String row; while ((row=reader.readLine())!=null) {
                String[] f=row.split("\\|",-1);
                Lineitem item=new Lineitem(Integer.parseInt(f[0]),Integer.parseInt(f[3]),f[11],f[12]);
                lines.put(item.getOrderKey()+":"+item.getLineNumber(),item);
                plan.initial.add(new Event(null,new Update<Lineitem>(Update.Operation.INSERT,item),0));
            }
        }
        plan.initial.get(plan.initial.size()-1).lastInitial=true;
        plan.initialSnapshot=oracle(orders,lines);
        // Check the starting database against the SQLite snapshot from the earlier validation.
        Map<String,Integer> sql=new TreeMap<>();
        for (String row:Files.readAllLines(directory.resolve("expected-insert.tsv"),StandardCharsets.UTF_8)) {
            String[] f=row.split("\t"); sql.put(f[0],Integer.parseInt(f[1]));
        }
        if (!sql.equals(plan.initialSnapshot)) throw new AssertionError("Initial oracle differs from SQLite");
        List<Order> candidates=new ArrayList<>(); Set<Integer> keys=new HashSet<>();
        for (Order order:orders.values()) if (order.getOrderDate().compareTo("1993-07-01")>=0
                && order.getOrderDate().compareTo("1993-10-01")<0) {
            candidates.add(order); keys.add(order.getOrderKey());
        }
        List<Lineitem> candidateLines=new ArrayList<>();
        for (Lineitem item:lines.values()) if (keys.contains(item.getOrderKey())) candidateLines.add(item);
        Random random=new Random(20261008L);
        String[] priorities={"1-URGENT","2-HIGH","3-MEDIUM","4-NOT SPECIFIED","5-LOW"};
        Map<String,Integer> before=plan.initialSnapshot;
        for (int i=0;i<600;i++) {
            int phase=i<100 ? 1 : 2;
            Update.Operation operation=random.nextBoolean() ? Update.Operation.INSERT : Update.Operation.DELETE;
            Event event;
            if (random.nextInt(10)<4) {
                Order old=candidates.get(random.nextInt(candidates.size()));
                Order item=new Order(old.getOrderKey(),priorities[random.nextInt(priorities.length)],old.getOrderDate());
                event=new Event(new Update<Order>(operation,item),null,phase);
                if (phase==2) plan.orderUpdates++;
            } else {
                Lineitem old=candidateLines.get(random.nextInt(candidateLines.size()));
                Lineitem item=new Lineitem(old.getOrderKey(),old.getLineNumber(),"1993-08-01",
                        random.nextBoolean() ? "1993-08-05" : "1993-08-01");
                event=new Event(null,new Update<Lineitem>(operation,item),phase);
                if (phase==2) plan.lineUpdates++;
            }
            if (phase==1) plan.warmup.add(event); else plan.measured.add(event);
            if (phase==2) {if (operation==Update.Operation.INSERT) plan.inserts++; else plan.deletes++;}
            apply(event,orders,lines); Map<String,Integer> after=oracle(orders,lines);
            Set<String> groups=new TreeSet<>(before.keySet()); groups.addAll(after.keySet());
            List<String> changes=phase==1 ? plan.warmupChanges : plan.measuredChanges;
            for (String group:groups) if (!Objects.equals(before.getOrDefault(group,0),after.getOrDefault(group,0)))
                changes.add(group+" -> "+after.getOrDefault(group,0));
            before=after;
            if (i==99) plan.warmupSnapshot=new TreeMap<>(after);
        }
        plan.finalSnapshot=new TreeMap<>(before);
        // Persist the exact timed workload for inspection and reproduction.
        StringBuilder workload=new StringBuilder("phase\trelation\toperation\torderKey\tlineNumber\tpriority\torderDate\tcommitDate\treceiptDate\n");
        List<Event> replay=new ArrayList<>(plan.warmup); replay.addAll(plan.measured);
        for (Event event:replay) {
            workload.append(event.phase==1 ? "warmup\t" : "measured\t");
            if (event.order!=null) {
                Order o=event.order.getData(); workload.append("orders\t").append(event.order.getOperation())
                    .append('\t').append(o.getOrderKey()).append("\t\t").append(o.getPriority())
                    .append('\t').append(o.getOrderDate()).append("\t\t\n");
            } else {
                Lineitem l=event.lineitem.getData(); workload.append("lineitem\t").append(event.lineitem.getOperation())
                    .append('\t').append(l.getOrderKey()).append('\t').append(l.getLineNumber())
                    .append("\t\t\t").append(l.getCommitDate()).append('\t').append(l.getReceiptDate()).append('\n');
            }
        }
        Files.write(directory.resolve("performance-workload.tsv"),workload.toString().getBytes(StandardCharsets.UTF_8));
        Files.write(directory.resolve("performance-oracle-warmup-changes.txt"),plan.warmupChanges,StandardCharsets.UTF_8);
        Files.write(directory.resolve("performance-oracle-measured-changes.txt"),plan.measuredChanges,StandardCharsets.UTF_8);
        List<String> finalRows=new ArrayList<>();
        for (Map.Entry<String,Integer> row:plan.finalSnapshot.entrySet())
            finalRows.add(row.getKey()+"\t"+row.getValue());
        Files.write(directory.resolve("performance-oracle-final.tsv"),finalRows,StandardCharsets.UTF_8);
        return plan;
    }
    private static String run(Plan plan,boolean incremental,int repetition) throws Exception {
        PHASE=0; SNAPSHOT.clear(); CHANGES.clear(); ACK.drainPermits();
        PRELOAD=new CountDownLatch(plan.initial.size()); OPERATOR_NANOS.set(0); ELAPSED_NANOS=0;
        StreamExecutionEnvironment env=StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1); env.setBufferTimeout(0);
        DataStream<Event> source=env.addSource(new ExperimentSource(plan,incremental),TypeInformation.of(Event.class));
        if (incremental) {
            DataStream<Update<Order>> orders=source.filter(e -> e.order!=null).map(e -> e.order)
                    .returns(TypeInformation.of(new TypeHint<Update<Order>>() {}));
            DataStream<Update<Lineitem>> lines=source.filter(e -> e.lineitem!=null).map(e -> e.lineitem)
                    .returns(TypeInformation.of(new TypeHint<Update<Lineitem>>() {}));
            orders.connect(lines).keyBy(e -> e.getData().getOrderKey(),e -> e.getData().getOrderKey())
                    .process(new TimedMembership()).keyBy(e -> e.getData().getPriority())
                    .process(new TimedPriorityCounter()).addSink(new SnapshotSink());
        } else {
            source.keyBy(e -> "ALL").process(new FullRecompute()).addSink(new SnapshotSink());
        }
        String method=incremental ? "incremental" : "full_recompute";
        env.execute("Q4 performance "+method+" repetition "+repetition);
        if (ELAPSED_NANOS<=0) throw new AssertionError("No measured interval");
        assertSnapshot(plan.finalSnapshot,"final"); assertChanges(plan.measuredChanges,"final");
        double elapsed=ELAPSED_NANOS/1e6,operator=OPERATOR_NANOS.get()/1e6;
        String row=String.format(Locale.ROOT,"%s,%d,%d,%.6f,%.6f,%.3f,%d,PASS",
                method,repetition,plan.measured.size(),elapsed,operator,
                plan.measured.size()*1e9/ELAPSED_NANOS,plan.measuredChanges.size());
        System.out.println("PERFORMANCE RESULT "+row);
        return row;
    }
    public static void main(String[] args) throws Exception {
        Path directory=Paths.get(args.length==0 ? "data/tpch-sf001" : args[0]);
        Plan plan=plan(directory); CURRENT=plan;
        if (args.length>1 && "--export-only".equals(args[1])) {
            System.out.println("Workload exported: 100 warmup + 500 measured updates"); return;
        }
        System.out.println("Measured workload: 500 events, orders="+plan.orderUpdates+", lineitems="+plan.lineUpdates
                +", INSERT/upsert="+plan.inserts+", DELETE="+plan.deletes+", result changes="+plan.measuredChanges.size());
        List<String> rows=new ArrayList<>();
        rows.add("method,repetition,updates,elapsed_ms,operator_ms,serialized_updates_per_second,result_changes,correctness");
        Path results=directory.resolve("performance-results.csv");
        for (int repetition=1;repetition<=3;repetition++) {
            boolean firstIncremental=repetition%2==1;
            rows.add(run(plan,firstIncremental,repetition));
            Files.write(results,rows,StandardCharsets.UTF_8);
            rows.add(run(plan,!firstIncremental,repetition));
            Files.write(results,rows,StandardCharsets.UTF_8);
        }
        System.out.println("Q4 PERFORMANCE EXPERIMENT PASS: all six runs match oracle change sequences and snapshots");
        System.out.println("Final snapshot: "+plan.finalSnapshot);
    }
}
