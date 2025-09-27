package com.example.springkafkademo.queueing;

/**
 * Comparison between normal and hot partition performance
 */
public class HotPartitionAnalysis {
    public final QueueingMetrics normalPartition;
    public final QueueingMetrics hotPartition;
    public final double latencyIncrease;
    public final double queueLengthIncrease;
    public final double utilizationIncrease;

    public HotPartitionAnalysis(QueueingMetrics normal, QueueingMetrics hot) {
        this.normalPartition = normal;
        this.hotPartition = hot;
        this.latencyIncrease = (hot.avgResponseTime - normal.avgResponseTime) / normal.avgResponseTime;
        this.queueLengthIncrease = (hot.avgQueueLength - normal.avgQueueLength) / normal.avgQueueLength;
        this.utilizationIncrease = (hot.utilization - normal.utilization) / normal.utilization;
    }

    public void printAnalysis() {
        System.out.println("\n" + "=".repeat(60));
        System.out.println("HOT PARTITION QUEUEING ANALYSIS");
        System.out.println("=".repeat(60));

        System.out.println("\n📊 NORMAL PARTITION:");
        System.out.println(normalPartition);

        System.out.println("\n🔥 HOT PARTITION:");
        System.out.println(hotPartition);

        System.out.println("\n📈 PERFORMANCE IMPACT:");
        System.out.printf("Latency Increase: %.1f%% (+%.0f ms)\n",
                         latencyIncrease * 100,
                         (hotPartition.avgResponseTime - normalPartition.avgResponseTime) * 1000);
        System.out.printf("Queue Length Increase: %.1f%% (+%.1f messages)\n",
                         queueLengthIncrease * 100,
                         hotPartition.avgQueueLength - normalPartition.avgQueueLength);
        System.out.printf("Utilization Increase: %.1f%% (%.1f%% → %.1f%%)\n",
                         utilizationIncrease * 100,
                         normalPartition.utilization * 100,
                         hotPartition.utilization * 100);

        // Recommendations
        System.out.println("\n💡 RECOMMENDATIONS:");
        if (hotPartition.utilization > 0.8) {
            System.out.println("⚠️  CRITICAL: Hot partition utilization > 80% - System approaching instability");
            System.out.println("   → Implement immediate load balancing");
        } else if (hotPartition.utilization > 0.6) {
            System.out.println("⚠️  WARNING: Hot partition utilization > 60% - Performance degradation likely");
            System.out.println("   → Consider load balancing solutions");
        }

        if (latencyIncrease > 2.0) {
            System.out.println("⚠️  CRITICAL: Latency increased by > 200%");
            System.out.println("   → Immediate action required");
        }
    }
}
