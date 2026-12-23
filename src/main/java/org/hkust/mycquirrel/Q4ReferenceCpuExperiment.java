package org.hkust.mycquirrel;

import java.io.*;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

/** Changes only this JVM's CPU affinity, including all its existing threads, between jobs.
 * Native taskset is available in the existing Linux container. Restore affinity on exit.
 */
public class Q4ReferenceCpuExperiment {
    static String allowed(Path status)throws Exception {
        for(String line:Files.readAllLines(status,StandardCharsets.UTF_8))
            if(line.startsWith("Cpus_allowed_list:"))return line.substring(line.indexOf(':')+1).trim();
        throw new AssertionError("Missing CPU affinity");
    }
    static void bind(String cpus,String pid,Path log)throws Exception {
        StringBuilder attempts=new StringBuilder();
        for(int attempt=1;attempt<=5;attempt++) {
            Path current=log.resolveSibling(log.getFileName()+".attempt-"+attempt);
            Process process=new ProcessBuilder("taskset","-apc",cpus,pid).redirectErrorStream(true)
                    .redirectOutput(current.toFile()).start();
            int code=process.waitFor();
            String output=new String(Files.readAllBytes(current),StandardCharsets.UTF_8);
            attempts.append("ATTEMPT ").append(attempt).append(" exit=").append(code).append('\n').append(output);
            Files.write(log,attempts.toString().getBytes(StandardCharsets.UTF_8));
            // taskset enumerates threads that can exit between listing and setaffinity.
            // Retry only that transient error, never ignore a permission/configuration error.
            if(code!=0 && !output.contains("No such process"))
                throw new IllegalStateException("taskset failed, see "+log);
            boolean matches=allowed(Paths.get("/proc/self/status")).equals(cpus);
            try(DirectoryStream<Path> tasks=Files.newDirectoryStream(Paths.get("/proc/self/task"))){
                for(Path task:tasks)try {
                    if(!allowed(task.resolve("status")).equals(cpus)) matches=false;
                }catch(NoSuchFileException exitedThread){/* Thread exited during audit. */}
            }
            if(code==0 && matches)return;
            Thread.sleep(50);
        }
        throw new IllegalStateException("Could not obtain verified JVM CPU binding, see "+log);
    }
    public static void main(String[] args)throws Exception {
        if(args.length<3)throw new IllegalArgumentException("data workload NEW-output [rounds]");
        Path data=Paths.get(args[0]).toAbsolutePath(),workload=Paths.get(args[1]).toAbsolutePath(),output=Paths.get(args[2]).toAbsolutePath();
        int rounds=args.length>3?Integer.parseInt(args[3]):5;
        Files.createDirectory(output);Q4ReferenceExperiment.Plan plan=Q4ReferenceExperiment.load(data,workload);
        String pid=ManagementFactory.getRuntimeMXBean().getName().split("@")[0];
        String original=allowed(Paths.get("/proc/self/status"));
        Files.write(output.resolve("original-cpu-affinity.txt"),original.getBytes(StandardCharsets.UTF_8));
        List<String> rows=new ArrayList<>();
        rows.add("logical_cpus,method,parallelism,repetition,orders,lineitems,warmup_updates,measured_updates,elapsed_ms,observed_updates_per_second,result_updates,status");
        int[][] schedules={{1,2,4},{4,2,1},{2,1,4},{4,1,2},{2,4,1}};
        try {
            for(int r=1;r<=rounds;r++)for(int c:schedules[(r-1)%schedules.length]){
                String cpus=c==1?"0":"0-"+(c-1);
                bind(cpus,pid,output.resolve("affinity-r"+r+"-c"+c+".log"));
                String row=Q4ReferenceExperiment.run(plan,output,c,r,"reference");
                Path run=output.resolve("r"+r+"-p"+c+"-reference");
                for(String op:new String[]{"leaf","root","distinct"})for(int i=0;i<c;i++)
                    if(!allowed(run.resolve("cpu-"+op+"-"+i+".txt")).equals(cpus))throw new AssertionError("Operator CPU mismatch");
                rows.add(c+","+row);Files.write(output.resolve("results.csv"),rows,StandardCharsets.UTF_8);
            }
        }finally {bind(original,pid,output.resolve("restore-affinity.log"));}
        System.out.println("Q4 REFERENCE CPU AFFINITY PASS: "+rounds+" rounds x 1/2/4 logical CPUs; operator-thread affinity verified");
    }
}
