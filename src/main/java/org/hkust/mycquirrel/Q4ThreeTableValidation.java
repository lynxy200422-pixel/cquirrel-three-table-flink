package org.hkust.mycquirrel;

import java.nio.file.*;
import java.util.*;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.hkust.mycquirrel.Q4ThreeTablePipeline.Customer;
import org.hkust.mycquirrel.Q4ThreeTablePipeline.CustomerOrder;

public final class Q4ThreeTableValidation {
    public static void main(String[] args) throws Exception {
        Path input=Paths.get(args[0]), output=Paths.get(args[1]);
        int p=Integer.parseInt(args[2]);
        Files.createDirectory(output);
        List<Update<CustomerOrder>> orders=new ArrayList<>();
        List<Update<Lineitem>> lines=new ArrayList<>();
        List<Update<Customer>> customers=new ArrayList<>();
        for(String s:Files.readAllLines(input.resolve("orders.tsv"))) {
            String[] f=s.split("\t");
            orders.add(new Update<>(Update.Operation.INSERT,new CustomerOrder(Integer.parseInt(f[1]),
                    new Order(Integer.parseInt(f[0]),f[2],f[3]))));
        }
        for(String s:Files.readAllLines(input.resolve("lineitem.tsv"))) {
            String[] f=s.split("\t");
            lines.add(new Update<>(Update.Operation.INSERT,new Lineitem(Integer.parseInt(f[0]),
                    Integer.parseInt(f[1]),f[2],f[3])));
        }
        for(String s:Files.readAllLines(input.resolve("customer.tsv"))) {
            String[] f=s.split("\t");
            customers.add(new Update<>(Update.Operation.valueOf(f[0]),new Customer(Integer.parseInt(f[1]),f[2])));
        }
        List<String> updates=Collections.emptyList();
        List<Integer> points=new ArrayList<>();
        boolean mixed=Files.exists(input.resolve("points.txt"));
        if(mixed) {
            updates=Files.readAllLines(input.resolve("updates.tsv"));
            for(String n:Files.readAllLines(input.resolve("points.txt"))) points.add(Integer.parseInt(n));
        } else for(int n=1;n<=customers.size();n++) points.add(n);
        int applied=0;
        for(int n:points) {
            while(mixed && applied<n) {
                String[] f=updates.get(applied++).split("\\t");
                Update.Operation op=Update.Operation.valueOf(f[1]);
                switch(f[0]) {
                    case "C":
                        customers.add(new Update<>(op,new Customer(Integer.parseInt(f[2]),f[3])));
                        break;
                    case "O":
                        orders.add(new Update<>(op,new CustomerOrder(Integer.parseInt(f[3]),
                                new Order(Integer.parseInt(f[2]),f[4],f[5]))));
                        break;
                    case "L":
                        lines.add(new Update<>(op,new Lineitem(Integer.parseInt(f[2]),Integer.parseInt(f[3]),f[4],f[5])));
                        break;
                    default: throw new IllegalArgumentException("Unknown relation "+f[0]);
                }
            }
            StreamExecutionEnvironment env=StreamExecutionEnvironment.createLocalEnvironment(p);
            env.setParallelism(p);
            Path log=output.resolve("changelog-"+n+".txt").toAbsolutePath();
            Q4ThreeTablePipeline.build(
                    env.fromCollection(mixed?customers:customers.subList(0,n),TypeInformation.of(new TypeHint<Update<Customer>>(){})),
                    env.fromCollection(orders,TypeInformation.of(new TypeHint<Update<CustomerOrder>>(){})),
                    env.fromCollection(lines,TypeInformation.of(new TypeHint<Update<Lineitem>>(){})))
                    .addSink(new Q4ParallelValidation.ChangelogFileSink(log.toString())).setParallelism(1);
            env.execute("Three-table Q4 prefix "+n);
            Map<String,Integer> actual=new TreeMap<>(), expected=new TreeMap<>();
            for(String s:Files.readAllLines(log)) {
                String[] f=s.split(" -> ");
                int count=Integer.parseInt(f[1]);
                if(count==0) actual.remove(f[0]); else actual.put(f[0],count);
            }
            for(String s:Files.readAllLines(input.resolve("expected-"+n+".tsv"))) {
                String[] f=s.split("\t");
                expected.put(f[0],Integer.parseInt(f[1]));
            }
            if(!actual.equals(expected)) throw new AssertionError("Prefix "+n+": "+actual+" != "+expected);
            System.out.println("PASS p="+p+" prefix "+n+": "+actual);
        }
    }
}
