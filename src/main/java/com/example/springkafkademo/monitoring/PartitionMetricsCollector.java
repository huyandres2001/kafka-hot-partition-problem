package com.example.springkafkademo.monitoring;

import org.apache.kafka.clients.admin.*;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Partition Metrics Collector
 * Monitors partition-level metrics to analyze hot partition problems
 * and effectiveness of different solutions.
 */
@Component
public class PartitionMetricsCollector {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    private AdminClient adminClient;
    private final Map<String, Map<Integer, AtomicLong>> topicPartitionCounts = new ConcurrentHashMap<>();
    private final Map<String, Long> baselineMetrics = new ConcurrentHashMap<>();

    public void initialize() {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        this.adminClient = AdminClient.create(props);
    }

    public void createTopicsIfNotExist(List<String> topicNames) {
        if (adminClient == null) {
            initialize();
        }

        try {
            Set<String> existingTopics = adminClient.listTopics().names().get();
            List<NewTopic> topicsToCreate = new ArrayList<>();

            for (String topicName : topicNames) {
                if (!existingTopics.contains(topicName)) {
                    NewTopic newTopic = new NewTopic(topicName, 8, (short) 1);
                    topicsToCreate.add(newTopic);
                    System.out.println("Creating topic: " + topicName);
                }
            }

            if (!topicsToCreate.isEmpty()) {
                adminClient.createTopics(topicsToCreate).all().get();
                System.out.println("Successfully created " + topicsToCreate.size() + " topics");
            }

        } catch (InterruptedException | ExecutionException e) {
            throw new RuntimeException("Failed to create topics", e);
        }
    }

    public CompletableFuture<Map<String, PartitionMetrics>> collectPartitionMetrics(List<String> topicNames) {
        if (adminClient == null) {
            initialize();
        }

        return CompletableFuture.supplyAsync(() -> {
            Map<String, PartitionMetrics> metricsMap = new HashMap<>();

            for (String topicName : topicNames) {
                try {
                    PartitionMetrics metrics = collectTopicMetrics(topicName);
                    metricsMap.put(topicName, metrics);
                } catch (Exception e) {
                    System.err.println("Failed to collect metrics for topic: " + topicName);
                    e.printStackTrace();
                }
            }

            return metricsMap;
        });
    }

    private PartitionMetrics collectTopicMetrics(String topicName) throws ExecutionException, InterruptedException {
        // Get topic description
        TopicDescription topicDesc = adminClient.describeTopics(Collections.singletonList(topicName))
                .topicNameValues().get(topicName).get();

        int partitionCount = topicDesc.partitions().size();
        Map<Integer, Long> partitionSizes = new HashMap<>();
        Map<Integer, Long> partitionOffsets = new HashMap<>();

        // Collect partition offsets (end offsets indicate message count)
        List<TopicPartition> topicPartitions = new ArrayList<>();
        for (int i = 0; i < partitionCount; i++) {
            topicPartitions.add(new TopicPartition(topicName, i));
        }

        Map<TopicPartition, OffsetSpec> offsetSpecs = new HashMap<>();
        topicPartitions.forEach(tp -> offsetSpecs.put(tp, OffsetSpec.latest()));

        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> offsets =
                adminClient.listOffsets(offsetSpecs).all().get();

        for (TopicPartition tp : topicPartitions) {
            long endOffset = offsets.get(tp).offset();
            partitionOffsets.put(tp.partition(), endOffset);
            partitionSizes.put(tp.partition(), endOffset);
        }

        return new PartitionMetrics(topicName, partitionCount, partitionSizes, partitionOffsets);
    }

    public void recordMessage(String topicName, int partition) {
        topicPartitionCounts.computeIfAbsent(topicName, k -> new ConcurrentHashMap<>())
                .computeIfAbsent(partition, k -> new AtomicLong(0))
                .incrementAndGet();
    }

    public PartitionAnalysis analyzePartitionDistribution(String topicName) {
        Map<Integer, AtomicLong> partitionCounts = topicPartitionCounts.get(topicName);
        if (partitionCounts == null || partitionCounts.isEmpty()) {
            return new PartitionAnalysis(topicName, 0, 0, 0, 0, Collections.emptyMap());
        }

        long totalMessages = partitionCounts.values().stream().mapToLong(AtomicLong::get).sum();
        long maxMessages = partitionCounts.values().stream().mapToLong(AtomicLong::get).max().orElse(0);
        long minMessages = partitionCounts.values().stream().mapToLong(AtomicLong::get).min().orElse(0);
        double avgMessages = (double) totalMessages / partitionCounts.size();

        // Calculate distribution metrics
        double variance = partitionCounts.values().stream()
                .mapToDouble(count -> Math.pow(count.get() - avgMessages, 2))
                .sum() / partitionCounts.size();
        double standardDeviation = Math.sqrt(variance);

        // Calculate coefficient of variation (CV) - lower is better
        double coefficientOfVariation = standardDeviation / avgMessages;

        Map<Integer, Long> distribution = new HashMap<>();
        partitionCounts.forEach((partition, count) -> distribution.put(partition, count.get()));

        return new PartitionAnalysis(topicName, totalMessages, maxMessages, minMessages,
                coefficientOfVariation, distribution);
    }

    public void printPartitionAnalysis(List<String> topicNames) {
        System.out.println("\n" + "=".repeat(80));
        System.out.println("PARTITION DISTRIBUTION ANALYSIS");
        System.out.println("=".repeat(80));

        for (String topicName : topicNames) {
            PartitionAnalysis analysis = analyzePartitionDistribution(topicName);
            if (analysis.totalMessages > 0) {
                printAnalysisForTopic(analysis);
            }
        }
    }

    private void printAnalysisForTopic(PartitionAnalysis analysis) {
        System.out.println("\nTopic: " + analysis.topicName);
        System.out.println("Total Messages: " + analysis.totalMessages);
        System.out.println("Max Messages per Partition: " + analysis.maxMessages);
        System.out.println("Min Messages per Partition: " + analysis.minMessages);
        System.out.printf("Coefficient of Variation: %.4f (lower = more balanced)%n", analysis.coefficientOfVariation);

        // Hot partition detection
        double hotThreshold = analysis.totalMessages * 0.25; // 25% of total messages
        List<Integer> hotPartitions = analysis.partitionDistribution.entrySet().stream()
                .filter(entry -> entry.getValue() > hotThreshold)
                .map(Map.Entry::getKey)
                .sorted()
                .toList();

        if (!hotPartitions.isEmpty()) {
            System.out.println("🔥 HOT PARTITIONS DETECTED: " + hotPartitions);
        } else {
            System.out.println("✅ No hot partitions detected");
        }

        System.out.println("Partition Distribution:");
        analysis.partitionDistribution.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .forEach(entry -> {
                    double percentage = (entry.getValue() * 100.0) / analysis.totalMessages;
                    String indicator = entry.getValue() > hotThreshold ? " 🔥" : "";
                    System.out.printf("  Partition %d: %d messages (%.1f%%)%s%n",
                            entry.getKey(), entry.getValue(), percentage, indicator);
                });
    }

    public void compareApproaches(Map<String, PartitionAnalysis> analyses) {
        System.out.println("\n" + "=".repeat(80));
        System.out.println("SOLUTION COMPARISON");
        System.out.println("=".repeat(80));

        System.out.printf("%-25s %-15s %-15s %-15s %-15s%n",
                "Approach", "Total Msgs", "CV Score", "Hot Partitions", "Balance Rating");
        System.out.println("-".repeat(80));

        analyses.forEach((approach, analysis) -> {
            double hotThreshold = analysis.totalMessages * 0.25;
            long hotPartitionCount = analysis.partitionDistribution.values().stream()
                    .mapToLong(Long::longValue)
                    .filter(count -> count > hotThreshold)
                    .count();

            String balanceRating = getBalanceRating(analysis.coefficientOfVariation);

            System.out.printf("%-25s %-15d %-15.4f %-15d %-15s%n",
                    approach, analysis.totalMessages, analysis.coefficientOfVariation,
                    hotPartitionCount, balanceRating);
        });

        // Recommend best approach
        String bestApproach = analyses.entrySet().stream()
                .min(Map.Entry.comparingByValue(Comparator.comparingDouble(a -> a.coefficientOfVariation)))
                .map(Map.Entry::getKey)
                .orElse("None");

        System.out.println("\n🏆 RECOMMENDED APPROACH: " + bestApproach);
    }

    private String getBalanceRating(double cv) {
        if (cv < 0.1) return "Excellent";
        if (cv < 0.3) return "Good";
        if (cv < 0.5) return "Fair";
        return "Poor";
    }

    public void close() {
        if (adminClient != null) {
            adminClient.close();
        }
    }

    // Data classes
    public static class PartitionMetrics {
        public final String topicName;
        public final int partitionCount;
        public final Map<Integer, Long> partitionSizes;
        public final Map<Integer, Long> partitionOffsets;

        public PartitionMetrics(String topicName, int partitionCount,
                               Map<Integer, Long> partitionSizes,
                               Map<Integer, Long> partitionOffsets) {
            this.topicName = topicName;
            this.partitionCount = partitionCount;
            this.partitionSizes = partitionSizes;
            this.partitionOffsets = partitionOffsets;
        }
    }

    public static class PartitionAnalysis {
        public final String topicName;
        public final long totalMessages;
        public final long maxMessages;
        public final long minMessages;
        public final double coefficientOfVariation;
        public final Map<Integer, Long> partitionDistribution;

        public PartitionAnalysis(String topicName, long totalMessages, long maxMessages,
                               long minMessages, double coefficientOfVariation,
                               Map<Integer, Long> partitionDistribution) {
            this.topicName = topicName;
            this.totalMessages = totalMessages;
            this.maxMessages = maxMessages;
            this.minMessages = minMessages;
            this.coefficientOfVariation = coefficientOfVariation;
            this.partitionDistribution = partitionDistribution;
        }
    }
}