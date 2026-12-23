package org.hkust.mycquirrel;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
/** Print actual priority routing for the benchmark's fixed maxParallelism=128. */
public class Q4KeyPartitionAudit {
    public static void main(String[] args) {
        System.out.println("parallelism,priority,worker");
        for(int p:new int[]{1,2,4})
            for(String priority:new String[]{"1-URGENT","2-HIGH","3-MEDIUM","4-NOT SPECIFIED","5-LOW"})
                System.out.println(p+","+priority+","+KeyGroupRangeAssignment.assignKeyToParallelOperator(priority,128,p));
    }
}
