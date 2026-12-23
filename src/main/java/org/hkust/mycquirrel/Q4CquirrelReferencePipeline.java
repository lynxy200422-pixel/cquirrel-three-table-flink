package org.hkust.mycquirrel;

import org.apache.flink.streaming.api.datastream.DataStream;

/** Query-specific reconstruction of Cquirrel Q4's published operator structure.
 * Orders leaf -> Lineitem root -> COUNT DISTINCT. Original fused pipeline is separate.
 */
public final class Q4CquirrelReferencePipeline {
    private Q4CquirrelReferencePipeline() {}
    public static DataStream<String> build(DataStream<Update<Order>> orders,DataStream<Update<Lineitem>> lines) {
        return build(orders,lines,new Q4OrdersLeafFunction(),new Q4LineitemRootFunction(),new Q4CountDistinctFunction());
    }
    static DataStream<String> build(DataStream<Update<Order>> orders,DataStream<Update<Lineitem>> lines,
            Q4OrdersLeafFunction leaf,Q4LineitemRootFunction root,Q4CountDistinctFunction distinct) {
        DataStream<Q4OrderStatus> status=orders.keyBy(e->e.getData().getOrderKey()).process(leaf)
                .name("Cquirrel Q4 Orders leaf status");
        return status.connect(lines).keyBy(e->e.getOrder().getOrderKey(),e->e.getData().getOrderKey())
                .process(root).name("Cquirrel Q4 Lineitem root join delta")
                .keyBy(e->e.getOrder().getPriority()).process(distinct).name("Cquirrel Q4 COUNT DISTINCT");
    }
}
