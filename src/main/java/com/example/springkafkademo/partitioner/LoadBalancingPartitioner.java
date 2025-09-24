package com.example.springkafkademo.partitioner;

import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.PartitionInfo;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Custom Load Balancing Partitioner - Solution 2
 * This partitioner implements intelligent load balancing by:
 * 1. Tracking message counts per partition
 * 2. Distributing hot keys across least loaded partitions
 * 3. Using round-robin for regular keys
 * 4. Implementing backpressure for overloaded partitions
 */
public class LoadBalancingPartitioner implements Partitioner {

    private final Map<String, AtomicLong> partitionMessageCount = new ConcurrentHashMap<>();
    private final Map<String, Integer> hotKeyRoundRobin = new ConcurrentHashMap<>();
    private final Set<String> hotKeys = new HashSet<>();
    private final Random random = new Random();

    // Configuration
    private static final int HOT_KEY_THRESHOLD = 100; // Messages per key to consider it "hot"
    private static final double LOAD_BALANCE_THRESHOLD = 1.5; // Max load ratio between partitions

    @Override
    public void configure(Map<String, ?> configs) {
        // Initialize hot keys (in real scenario, this could come from configuration or monitoring)
        hotKeys.add("user-12345");
        hotKeys.add("user-99999");
        hotKeys.add("user-88888");
    }

    @Override
    public int partition(String topic, Object key, byte[] keyBytes, Object value,
                        byte[] valueBytes, Cluster cluster) {

        List<PartitionInfo> partitions = cluster.partitionsForTopic(topic);
        int numPartitions = partitions.size();

        if (key == null || keyBytes == null) {
            // No key provided, use random partitioning
            return random.nextInt(numPartitions);
        }

        String keyString = key.toString();

        // Extract base key (remove composite parts if present)
        String baseKey = extractBaseKey(keyString);

        if (hotKeys.contains(baseKey)) {
            return handleHotKey(topic, keyString, numPartitions);
        } else {
            return handleRegularKey(topic, keyString, numPartitions);
        }
    }

    private String extractBaseKey(String compositeKey) {
        // Extract userId from composite key format: userId:sessionId:timeBucket
        return compositeKey.split(":")[0];
    }

    private int handleHotKey(String topic, String key, int numPartitions) {
        // For hot keys, use intelligent load balancing
        int leastLoadedPartition = findLeastLoadedPartition(topic, numPartitions);

        // Update partition message count
        String partitionKey = topic + ":" + leastLoadedPartition;
        partitionMessageCount.computeIfAbsent(partitionKey, k -> new AtomicLong(0)).incrementAndGet();

        System.out.println("Hot key '" + key + "' -> Partition " + leastLoadedPartition +
                          " (Load: " + partitionMessageCount.get(partitionKey).get() + ")");

        return leastLoadedPartition;
    }

    private int handleRegularKey(String topic, String key, int numPartitions) {
        // For regular keys, use consistent hashing with load balancing
        int partition = Math.abs(key.hashCode()) % numPartitions;

        // Check if this partition is overloaded
        if (isPartitionOverloaded(topic, partition, numPartitions)) {
            // Find alternative partition
            partition = findAlternativePartition(topic, partition, numPartitions);
        }

        // Update partition message count
        String partitionKey = topic + ":" + partition;
        partitionMessageCount.computeIfAbsent(partitionKey, k -> new AtomicLong(0)).incrementAndGet();

        return partition;
    }

    private int findLeastLoadedPartition(String topic, int numPartitions) {
        int leastLoadedPartition = 0;
        long minLoad = Long.MAX_VALUE;

        for (int i = 0; i < numPartitions; i++) {
            String partitionKey = topic + ":" + i;
            long load = partitionMessageCount.getOrDefault(partitionKey, new AtomicLong(0)).get();

            if (load < minLoad) {
                minLoad = load;
                leastLoadedPartition = i;
            }
        }

        return leastLoadedPartition;
    }

    private boolean isPartitionOverloaded(String topic, int partition, int numPartitions) {
        String partitionKey = topic + ":" + partition;
        long currentLoad = partitionMessageCount.getOrDefault(partitionKey, new AtomicLong(0)).get();

        // Calculate average load across all partitions
        long totalLoad = 0;
        for (int i = 0; i < numPartitions; i++) {
            String key = topic + ":" + i;
            totalLoad += partitionMessageCount.getOrDefault(key, new AtomicLong(0)).get();
        }

        double averageLoad = (double) totalLoad / numPartitions;

        // Check if current partition load exceeds threshold
        return currentLoad > (averageLoad * LOAD_BALANCE_THRESHOLD);
    }

    private int findAlternativePartition(String topic, int originalPartition, int numPartitions) {
        // Find partition with load closest to average but below threshold
        long totalLoad = 0;
        for (int i = 0; i < numPartitions; i++) {
            String key = topic + ":" + i;
            totalLoad += partitionMessageCount.getOrDefault(key, new AtomicLong(0)).get();
        }

        double averageLoad = (double) totalLoad / numPartitions;
        double targetLoad = averageLoad * 0.8; // Target 80% of average load

        int bestPartition = originalPartition;
        double bestDifference = Double.MAX_VALUE;

        for (int i = 0; i < numPartitions; i++) {
            if (i == originalPartition) continue;

            String partitionKey = topic + ":" + i;
            long load = partitionMessageCount.getOrDefault(partitionKey, new AtomicLong(0)).get();
            double difference = Math.abs(load - targetLoad);

            if (difference < bestDifference) {
                bestDifference = difference;
                bestPartition = i;
            }
        }

        return bestPartition;
    }

    @Override
    public void close() {
        // Cleanup resources
        partitionMessageCount.clear();
        hotKeyRoundRobin.clear();
    }

    // Method to get partition statistics for monitoring
    public Map<String, Long> getPartitionStats(String topic, int numPartitions) {
        Map<String, Long> stats = new HashMap<>();
        for (int i = 0; i < numPartitions; i++) {
            String partitionKey = topic + ":" + i;
            long count = partitionMessageCount.getOrDefault(partitionKey, new AtomicLong(0)).get();
            stats.put("partition-" + i, count);
        }
        return stats;
    }
}