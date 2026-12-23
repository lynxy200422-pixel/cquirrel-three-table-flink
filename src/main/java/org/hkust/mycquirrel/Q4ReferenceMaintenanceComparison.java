package org.hkust.mycquirrel;

import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

/** Fresh Flink state per job, alternating three methods within one local JVM. */
public class Q4ReferenceMaintenanceComparison {
    public static void main(String[] args)throws Exception {
        if(args.length<3)throw new IllegalArgumentException("data workload NEW-output [repetitions]");
        Path data=Paths.get(args[0]).toAbsolutePath(),workload=Paths.get(args[1]).toAbsolutePath(),
                output=Paths.get(args[2]).toAbsolutePath();
        int repeats=args.length>3?Integer.parseInt(args[3]):5;
        Files.createDirectory(output);Q4ReferenceExperiment.Plan plan=Q4ReferenceExperiment.load(data,workload);
        List<String> rows=new ArrayList<>();
        rows.add("method,parallelism,repetition,orders,lineitems,warmup_updates,measured_updates,elapsed_ms,observed_updates_per_second,result_updates,status");
        String[][] schedule={{"reference","fused","full"},{"full","fused","reference"},{"fused","reference","full"},
                {"full","reference","fused"},{"reference","full","fused"}};
        for(int r=1;r<=repeats;r++)for(String method:schedule[(r-1)%schedule.length]) {
            rows.add(Q4ReferenceExperiment.run(plan,output,1,r,method));
            Files.write(output.resolve("results.csv"),rows,StandardCharsets.UTF_8);
        }
        System.out.println("Q4 THREE-METHOD MAINTENANCE PASS: "+repeats+" rounds x reference/fused/full, three SQL snapshots each");
    }
}
