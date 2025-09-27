package com.example.springkafkademo.queueing;

import com.example.springkafkademo.monitoring.LatencyTracker;
import com.example.springkafkademo.monitoring.PartitionMetricsCollector;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.Map;

/**
 * Analyzes Kafka partition performance using queueing theory
 * Combines real latency measurements with theoretical calculations
 */
@Component
public class QueueingAnalyzer {

    @Autowired
    private PartitionMetricsCollector metricsCollector;

    @Autowired
    private LatencyTracker latencyTracker;

    // Estimated parameters for Kafka consumer performance
    private static final double DEFAULT_CONSUMER_THROUGHPUT = 1000.0; // messages per second
    private static final int DEFAULT_BATCH_SIZE = 100;
    private static final double DEFAULT_FETCH_INTERVAL = 500.0; // milliseconds

    /**
     * Analyzes a specific topic using queueing theory
     */
    public QueueingAnalysisResult analyzeTopicPerformance(String topic, long observationWindowMs) {
        Map<Integer, PartitionAnalysis> partitionAnalyses = new HashMap<>();

        // Get partition distribution from metrics collector
        PartitionMetricsCollector.PartitionAnalysis distribution =
            metricsCollector.analyzePartitionDistribution(topic);

        if (distribution.totalMessages == 0) {
            return new QueueingAnalysisResult(topic, partitionAnalyses, "No data available");
        }

        // Analyze each partition
        for (Map.Entry<Integer, Long> entry : distribution.partitionDistribution.entrySet()) {
            int partition = entry.getKey();
            long messageCount = entry.getValue();

            if (messageCount > 0) {
                PartitionAnalysis analysis = analyzePartition(topic, partition, messageCount, observationWindowMs);
                partitionAnalyses.put(partition, analysis);
            }
        }

        // Determine if this is a hot partition scenario
        String scenario = determineScenario(distribution, partitionAnalyses);

        return new QueueingAnalysisResult(topic, partitionAnalyses, scenario);
    }

    /**
     * Analyzes individual partition performance
     */
    private PartitionAnalysis analyzePartition(String topic, int partition, long messageCount, long windowMs) {
        // Calculate arrival rate (messages per second)
        double arrivalRate = (messageCount * 1000.0) / windowMs;

        // Get actual latency measurements if available
        LatencyTracker.LatencyStats actualLatency = latencyTracker.getLatencyStats(topic, partition);

        // Calculate theoretical metrics using different queueing models
        QueueingMetrics mm1Metrics = null;
        QueueingMetrics kafkaMetrics = null;

        try {
            // M/M/1 model (basic queueing theory)
            mm1Metrics = QueueingTheoryModel.MM1Queue.calculate(arrivalRate, DEFAULT_CONSUMER_THROUGHPUT);

            // Kafka-specific model
            kafkaMetrics = QueueingTheoryModel.KafkaPartitionQueue.calculate(
                arrivalRate, DEFAULT_CONSUMER_THROUGHPUT, DEFAULT_BATCH_SIZE, DEFAULT_FETCH_INTERVAL);
        } catch (IllegalArgumentException e) {
            // System is overloaded
            return new PartitionAnalysis(partition, arrivalRate, actualLatency, null, null,
                                       "OVERLOADED: " + e.getMessage());
        }

        String status = determinePartitionStatus(arrivalRate, mm1Metrics);

        return new PartitionAnalysis(partition, arrivalRate, actualLatency, mm1Metrics, kafkaMetrics, status);
    }

    /**
     * Compares different solutions using queueing theory
     */
    public SolutionComparison compareSolutions(Map<String, String> topicToSolution, long windowMs) {
        Map<String, QueueingAnalysisResult> results = new HashMap<>();

        for (Map.Entry<String, String> entry : topicToSolution.entrySet()) {
            String topic = entry.getKey();
            String solution = entry.getValue();

            QueueingAnalysisResult result = analyzeTopicPerformance(topic, windowMs);
            results.put(solution, result);
        }

        return new SolutionComparison(results);
    }

    /**
     * Determines scenario type based on partition distribution
     */
    private String determineScenario(PartitionMetricsCollector.PartitionAnalysis distribution,
                                    Map<Integer, PartitionAnalysis> partitionAnalyses) {
        double hotThreshold = distribution.totalMessages * 0.25; // 25% threshold

        long hotPartitions = distribution.partitionDistribution.values().stream()
            .mapToLong(Long::longValue)
            .filter(count -> count > hotThreshold)
            .count();

        if (hotPartitions > 2) {
            return "SEVERE_IMBALANCE";
        } else if (hotPartitions > 0) {
            return "HOT_PARTITION_DETECTED";
        } else if (distribution.coefficientOfVariation > 0.5) {
            return "MODERATE_IMBALANCE";
        } else {
            return "BALANCED";
        }
    }

    /**
     * Determines partition status based on queueing metrics
     */
    private String determinePartitionStatus(double arrivalRate, QueueingMetrics metrics) {
        if (metrics == null) return "OVERLOADED";

        if (metrics.utilization > 0.9) {
            return "CRITICAL";
        } else if (metrics.utilization > 0.7) {
            return "WARNING";
        } else if (metrics.utilization > 0.5) {
            return "MODERATE";
        } else {
            return "OPTIMAL";
        }
    }

    // Data classes for analysis results

    public static class QueueingAnalysisResult {
        public final String topic;
        public final Map<Integer, PartitionAnalysis> partitionAnalyses;
        public final String scenario;

        public QueueingAnalysisResult(String topic, Map<Integer, PartitionAnalysis> partitionAnalyses, String scenario) {
            this.topic = topic;
            this.partitionAnalyses = partitionAnalyses;
            this.scenario = scenario;
        }

        public void printAnalysis() {
            System.out.println("\n" + "=".repeat(70));
            System.out.println("QUEUEING THEORY ANALYSIS: " + topic);
            System.out.println("Scenario: " + scenario);
            System.out.println("=".repeat(70));

            if (partitionAnalyses.isEmpty()) {
                System.out.println("No partition data available");
                return;
            }

            System.out.printf("%-9s %-12s %-8s %-15s %-15s %-10s%n",
                            "Partition", "Rate(msg/s)", "Status", "Utilization", "Latency(ms)", "Queue Length");
            System.out.println("-".repeat(70));

            partitionAnalyses.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .forEach(entry -> {
                    PartitionAnalysis analysis = entry.getValue();
                    QueueingMetrics metrics = analysis.kafkaMetrics != null ? analysis.kafkaMetrics : analysis.mm1Metrics;

                    String utilizationStr = metrics != null ? String.format("%.1f%%", metrics.utilization * 100) : "N/A";
                    String latencyStr = metrics != null ? String.format("%.0f", metrics.avgResponseTime * 1000) : "N/A";
                    String queueLengthStr = metrics != null ? String.format("%.1f", metrics.avgQueueLength) : "N/A";

                    System.out.printf("%-9d %-12.1f %-8s %-15s %-15s %-10s%n",
                                    analysis.partition, analysis.arrivalRate, analysis.status,
                                    utilizationStr, latencyStr, queueLengthStr);
                });

            // Print recommendations
            printRecommendations();
        }

        private void printRecommendations() {
            System.out.println("\n💡 RECOMMENDATIONS:");

            boolean hasCritical = partitionAnalyses.values().stream()
                .anyMatch(p -> "CRITICAL".equals(p.status) || "OVERLOADED".equals(p.status));

            boolean hasWarning = partitionAnalyses.values().stream()
                .anyMatch(p -> "WARNING".equals(p.status));

            if (hasCritical) {
                System.out.println("🚨 CRITICAL: Immediate action required");
                System.out.println("   → Implement load balancing (composite keys, custom partitioner)");
                System.out.println("   → Consider increasing partition count");
                System.out.println("   → Add more consumers if possible");
            } else if (hasWarning) {
                System.out.println("⚠️  WARNING: Performance degradation detected");
                System.out.println("   → Monitor closely and prepare load balancing solutions");
                System.out.println("   → Consider implementing composite key strategy");
            } else if ("HOT_PARTITION_DETECTED".equals(scenario)) {
                System.out.println("ℹ️  INFO: Hot partition detected but still manageable");
                System.out.println("   → Proactive load balancing recommended");
            } else {
                System.out.println("✅ OPTIMAL: System is well balanced");
            }
        }
    }

    public static class PartitionAnalysis {
        public final int partition;
        public final double arrivalRate;
        public final LatencyTracker.LatencyStats actualLatency;
        public final QueueingMetrics mm1Metrics;
        public final QueueingMetrics kafkaMetrics;
        public final String status;

        public PartitionAnalysis(int partition, double arrivalRate, LatencyTracker.LatencyStats actualLatency,
                               QueueingMetrics mm1Metrics, QueueingMetrics kafkaMetrics, String status) {
            this.partition = partition;
            this.arrivalRate = arrivalRate;
            this.actualLatency = actualLatency;
            this.mm1Metrics = mm1Metrics;
            this.kafkaMetrics = kafkaMetrics;
            this.status = status;
        }
    }

    public static class SolutionComparison {
        public final Map<String, QueueingAnalysisResult> results;

        public SolutionComparison(Map<String, QueueingAnalysisResult> results) {
            this.results = results;
        }

        public void printComparison() {
            System.out.println("\n" + "=".repeat(80));
            System.out.println("QUEUEING THEORY SOLUTION COMPARISON");
            System.out.println("=".repeat(80));

            System.out.printf("%-25s %-12s %-15s %-15s %-15s%n",
                            "Solution", "Scenario", "Avg Utilization", "Max Latency", "Hot Partitions");
            System.out.println("-".repeat(80));

            results.forEach((solution, result) -> {
                double avgUtilization = result.partitionAnalyses.values().stream()
                    .filter(p -> p.kafkaMetrics != null)
                    .mapToDouble(p -> p.kafkaMetrics.utilization)
                    .average().orElse(0.0);

                double maxLatency = result.partitionAnalyses.values().stream()
                    .filter(p -> p.kafkaMetrics != null)
                    .mapToDouble(p -> p.kafkaMetrics.avgResponseTime * 1000)
                    .max().orElse(0.0);

                long hotPartitions = result.partitionAnalyses.values().stream()
                    .filter(p -> "CRITICAL".equals(p.status) || "WARNING".equals(p.status))
                    .count();

                System.out.printf("%-25s %-12s %-15.1f%% %-15.0f ms %-15d%n",
                                solution, result.scenario, avgUtilization * 100, maxLatency, hotPartitions);
            });

            // Recommend best solution
            String bestSolution = results.entrySet().stream()
                .min((e1, e2) -> {
                    // Compare by number of hot partitions first, then by max utilization
                    long hot1 = e1.getValue().partitionAnalyses.values().stream()
                        .filter(p -> "CRITICAL".equals(p.status) || "WARNING".equals(p.status))
                        .count();
                    long hot2 = e2.getValue().partitionAnalyses.values().stream()
                        .filter(p -> "CRITICAL".equals(p.status) || "WARNING".equals(p.status))
                        .count();

                    if (hot1 != hot2) return Long.compare(hot1, hot2);

                    double util1 = e1.getValue().partitionAnalyses.values().stream()
                        .filter(p -> p.kafkaMetrics != null)
                        .mapToDouble(p -> p.kafkaMetrics.utilization)
                        .max().orElse(1.0);
                    double util2 = e2.getValue().partitionAnalyses.values().stream()
                        .filter(p -> p.kafkaMetrics != null)
                        .mapToDouble(p -> p.kafkaMetrics.utilization)
                        .max().orElse(1.0);

                    return Double.compare(util1, util2);
                })
                .map(Map.Entry::getKey)
                .orElse("None");

            System.out.println("\n🏆 RECOMMENDED SOLUTION: " + bestSolution);
        }
    }
}