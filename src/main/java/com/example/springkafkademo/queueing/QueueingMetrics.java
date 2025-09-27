package com.example.springkafkademo.queueing;

/**
 * Data class to hold queueing theory calculation results
 */
public class QueueingMetrics {
    public final double utilization;
    public final double avgQueueLength;
    public final double avgSystemLength;
    public final double avgWaitTime;      // Time waiting in queue (seconds)
    public final double avgResponseTime;  // Total time in system (seconds)
    public final String model;

    public QueueingMetrics(double utilization, double avgQueueLength, double avgSystemLength,
                          double avgWaitTime, double avgResponseTime, String model) {
        this.utilization = utilization;
        this.avgQueueLength = avgQueueLength;
        this.avgSystemLength = avgSystemLength;
        this.avgWaitTime = avgWaitTime;
        this.avgResponseTime = avgResponseTime;
        this.model = model;
    }

    @Override
    public String toString() {
        return String.format(
            "Model: %s\n" +
            "Utilization: %.1f%%\n" +
            "Avg Queue Length: %.2f messages\n" +
            "Avg System Length: %.2f messages\n" +
            "Avg Wait Time: %.0f ms\n" +
            "Avg Response Time: %.0f ms",
            model, utilization * 100, avgQueueLength, avgSystemLength,
            avgWaitTime * 1000, avgResponseTime * 1000
        );
    }
}
