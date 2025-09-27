package com.example.springkafkademo.monitoring;

import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * Tracks message latency for queueing theory analysis
 * Measures end-to-end latency from producer send to consumer processing
 */
@Component
public class LatencyTracker {

    // Track message timestamps by topic and partition
    private final Map<String, Map<Integer, MessageLatencyStats>> partitionLatencies = new ConcurrentHashMap<>();

    // Track producer-side metrics
    private final Map<String, LongAdder> messagesSent = new ConcurrentHashMap<>();
    private final Map<String, AtomicLong> lastSendTime = new ConcurrentHashMap<>();

    public void recordMessageSent(String topic, int partition, long timestamp) {
        String partitionKey = topic + ":" + partition;

        // Update send count
        messagesSent.computeIfAbsent(partitionKey, k -> new LongAdder()).increment();

        // Update last send time for rate calculation
        lastSendTime.put(partitionKey, new AtomicLong(timestamp));

        // Track per-partition stats
        partitionLatencies.computeIfAbsent(topic, k -> new ConcurrentHashMap<>())
                         .computeIfAbsent(partition, k -> new MessageLatencyStats())
                         .recordSend(timestamp);
    }

    public void recordMessageProcessed(String topic, int partition, long sendTimestamp, long processTimestamp) {
        long latency = processTimestamp - sendTimestamp;

        partitionLatencies.computeIfAbsent(topic, k -> new ConcurrentHashMap<>())
                         .computeIfAbsent(partition, k -> new MessageLatencyStats())
                         .recordProcessed(latency);
    }

    public double calculateArrivalRate(String topic, int partition, long windowMs) {
        String partitionKey = topic + ":" + partition;
        LongAdder count = messagesSent.get(partitionKey);

        if (count == null) return 0.0;

        // Calculate messages per second over the window
        return (count.doubleValue() * 1000.0) / windowMs;
    }

    public LatencyStats getLatencyStats(String topic, int partition) {
        Map<Integer, MessageLatencyStats> topicStats = partitionLatencies.get(topic);
        if (topicStats == null) return new LatencyStats();

        MessageLatencyStats stats = topicStats.get(partition);
        if (stats == null) return new LatencyStats();

        return stats.getStats();
    }

    public LatencyStats getAggregatedLatencyStats(String topic) {
        Map<Integer, MessageLatencyStats> topicStats = partitionLatencies.get(topic);
        if (topicStats == null) return new LatencyStats();

        double totalLatency = 0;
        long totalCount = 0;
        double minLatency = Double.MAX_VALUE;
        double maxLatency = 0;

        for (MessageLatencyStats stats : topicStats.values()) {
            LatencyStats partitionStats = stats.getStats();
            if (partitionStats.count > 0) {
                totalLatency += partitionStats.averageLatency * partitionStats.count;
                totalCount += partitionStats.count;
                minLatency = Math.min(minLatency, partitionStats.minLatency);
                maxLatency = Math.max(maxLatency, partitionStats.maxLatency);
            }
        }

        if (totalCount == 0) return new LatencyStats();

        return new LatencyStats(
            totalLatency / totalCount,
            minLatency == Double.MAX_VALUE ? 0 : minLatency,
            maxLatency,
            totalCount
        );
    }

    public void reset() {
        partitionLatencies.clear();
        messagesSent.clear();
        lastSendTime.clear();
    }

    // Internal class to track per-partition latency statistics
    private static class MessageLatencyStats {
        private final LongAdder messageCount = new LongAdder();
        private final LongAdder totalLatency = new LongAdder();
        private volatile long minLatency = Long.MAX_VALUE;
        private volatile long maxLatency = 0;
        private volatile long firstSendTime = 0;
        private volatile long lastSendTime = 0;

        public void recordSend(long timestamp) {
            if (firstSendTime == 0) {
                firstSendTime = timestamp;
            }
            lastSendTime = timestamp;
        }

        public void recordProcessed(long latency) {
            messageCount.increment();
            totalLatency.add(latency);

            // Update min/max atomically (good enough for demo purposes)
            if (latency < minLatency) minLatency = latency;
            if (latency > maxLatency) maxLatency = latency;
        }

        public LatencyStats getStats() {
            long count = messageCount.longValue();
            if (count == 0) return new LatencyStats();

            return new LatencyStats(
                totalLatency.doubleValue() / count,
                minLatency == Long.MAX_VALUE ? 0 : minLatency,
                maxLatency,
                count
            );
        }
    }

    // Data class for latency statistics
    public static class LatencyStats {
        public final double averageLatency;  // milliseconds
        public final double minLatency;      // milliseconds
        public final double maxLatency;      // milliseconds
        public final long count;

        public LatencyStats() {
            this(0, 0, 0, 0);
        }

        public LatencyStats(double averageLatency, double minLatency, double maxLatency, long count) {
            this.averageLatency = averageLatency;
            this.minLatency = minLatency;
            this.maxLatency = maxLatency;
            this.count = count;
        }

        @Override
        public String toString() {
            if (count == 0) return "No latency data available";

            return String.format(
                "Avg: %.1f ms, Min: %.1f ms, Max: %.1f ms (n=%d)",
                averageLatency, minLatency, maxLatency, count
            );
        }
    }
}