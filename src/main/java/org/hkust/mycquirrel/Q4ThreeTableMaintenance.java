package org.hkust.mycquirrel;
import java.lang.management.ManagementFactory;
import java.nio.file.*;
import java.util.*;
public final class Q4ThreeTableMaintenance{
    public static void main(String[] args)throws Exception{
        Q4ThreeTableCpuExperiment.Plan plan=Q4ThreeTableCpuExperiment.Plan.load(Paths.get(args[0]));
        Path output=Files.createDirectory(Paths.get(args[1]).toAbsolutePath());
        String pid=ManagementFactory.getRuntimeMXBean().getName().split("@")[0];
        String original=Q4ReferenceCpuExperiment.allowed(Paths.get("/proc/self/status"));
        List<String> rows=new ArrayList<>();
        rows.add("method,logical_cpus,round,updates,elapsed_ns,updates_per_second,job_wall_ns");
        try{
            Q4ReferenceCpuExperiment.bind("0",pid,output.resolve("bind.log"));
            for(int r=1;r<=5;r++)for(boolean full:new boolean[]{r%2==0,r%2!=0}){
                String method=full?"full-scan":"incremental";
                Path dir=Files.createDirectory(output.resolve(method+"-r"+r));
                Q4ThreeTableCpuExperiment.fullScan=full;
                String row=Q4ThreeTableCpuExperiment.run(plan,dir,1,r,"0",1,false);
                rows.add(method+","+row);
                Files.write(output.resolve("results.csv"),rows);
                System.out.println("PASS "+method+","+row);
            }
        }finally{
            Q4ThreeTableCpuExperiment.fullScan=false;
            Q4ReferenceCpuExperiment.bind(original,pid,output.resolve("restore.log"));
        }
    }
}
