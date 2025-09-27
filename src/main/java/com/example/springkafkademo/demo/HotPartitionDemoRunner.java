package com.example.springkafkademo.demo;

import com.example.springkafkademo.monitoring.PartitionMetricsCollector;
import com.example.springkafkademo.producer.*;
import com.example.springkafkademo.queueing.HotPartitionAnalysis;
import com.example.springkafkademo.queueing.QueueingAnalyzer;
import com.example.springkafkademo.queueing.QueueingMetrics;
import com.example.springkafkademo.queueing.QueueingTheoryModel;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

import java.util.*;
import java.util.concurrent.CompletableFuture;

/**
 * Demo Runner for Hot Partition Solutions
 * This class orchestrates all demo scenarios and compares their effectiveness
 * in solving the hot partition problem in Kafka.
 */
@Component
public class HotPartitionDemoRunner implements CommandLineRunner {

    @Autowired
    private BaselineProducer baselineProducer;

    @Autowired
    private CompositeKeyProducer compositeKeyProducer;

    @Autowired
    private CustomPartitionerProducer customPartitionerProducer;

    @Autowired
    private KeySplittingProducer keySplittingProducer;

    @Autowired
    private PartitionMetricsCollector metricsCollector;

    @Autowired
    private QueueingAnalyzer queueingAnalyzer;

    @Value("${demo.message-count}")
    private int messageCount;

    @Value("${demo.hot-percentage}")
    private int hotPercentage;

    private final Scanner scanner = new Scanner(System.in);

    @Override
    public void run(String... args) throws Exception {
        printWelcomeMessage();

        while (true) {
            printMenu();
            String choice = scanner.nextLine().trim();

            switch (choice.toLowerCase()) {
                case "1":
                    runBaselineDemo();
                    break;
                case "2":
                    runCompositeKeyDemo();
                    break;
                case "3":
                    runCustomPartitionerDemo();
                    break;
                case "4":
                    runKeySplittingDemo();
                    break;
                case "5":
                    runAllDemosComparison();
                    break;
                case "6":
                    showMetricsAnalysis();
                    break;
                case "7":
                    showQueueingTheoryAnalysis();
                    break;
                case "8":
                    compareSolutionsWithQueueingTheory();
                    break;
                case "9":
                    resetDemoEnvironment();
                    break;
                case "h", "help":
                    printHelpInfo();
                    break;
                case "q", "quit", "exit":
                    System.out.println("Exiting Hot Partition Demo. Goodbye!");
                    return;
                default:
                    System.out.println("Invalid option. Please try again.");
            }
        }
    }

    private void printWelcomeMessage() {
        System.out.println("\n" + "=".repeat(80));
        System.out.println("🚀 KAFKA HOT PARTITION PROBLEM DEMO");
        System.out.println("=".repeat(80));
        System.out.println("This demo showcases various solutions to handle hot partition problems in Kafka:");
        System.out.println("• Baseline (Problem Demo) - Shows the hot partition issue");
        System.out.println("• Composite Key Solution - Uses compound keys for better distribution");
        System.out.println("• Custom Partitioner - Intelligent load balancing partitioner");
        System.out.println("• Key Splitting - Application-level key splitting strategies");
        System.out.println("\nDemo Configuration:");
        System.out.println("• Messages per demo: " + messageCount);
        System.out.println("• Hot user traffic: " + hotPercentage + "%");
        System.out.println("• Partitions per topic: 8");
        System.out.println("=".repeat(80));
    }

    private void printMenu() {
        System.out.println("\n📋 DEMO OPTIONS:");
        System.out.println("1. Baseline Demo (Hot Partition Problem)");
        System.out.println("2. Composite Key Solution");
        System.out.println("3. Custom Partitioner with Load Balancing");
        System.out.println("4. Application-Level Key Splitting");
        System.out.println("5. Run All Demos & Compare Results");
        System.out.println("6. Show Metrics Analysis");
        System.out.println("7. Queueing Theory Analysis");
        System.out.println("8. Compare Solutions with Queueing Theory");
        System.out.println("9. Reset Demo Environment");
        System.out.println("H. Help & Information");
        System.out.println("Q. Quit");
        System.out.print("\nSelect an option: ");
    }

    private void runBaselineDemo() {
        System.out.println("\n🔥 Running Baseline Demo - Hot Partition Problem");
        System.out.println("This demonstrates the classic hot partition issue where one user");
        System.out.println("generates " + hotPercentage + "% of all traffic, creating an unbalanced load.");

        ensureTopicsExist(Arrays.asList("hot-partition-demo"));

        long startTime = System.currentTimeMillis();
        baselineProducer.simulateHotPartitionTraffic(messageCount, hotPercentage);
        long endTime = System.currentTimeMillis();

        System.out.println("✅ Baseline demo completed in " + (endTime - startTime) + "ms");
        promptForContinue();
    }

    private void runCompositeKeyDemo() {
        System.out.println("\n🔑 Running Composite Key Solution Demo");
        System.out.println("This solution uses composite keys (userId:sessionId:timeBucket)");
        System.out.println("to distribute hot user traffic across multiple partitions.");

        ensureTopicsExist(Arrays.asList("hot-partition-demo-composite"));

        long startTime = System.currentTimeMillis();
        compositeKeyProducer.simulateCompositeKeyTraffic(messageCount, hotPercentage);
        long endTime = System.currentTimeMillis();

        System.out.println("✅ Composite key demo completed in " + (endTime - startTime) + "ms");
        promptForContinue();
    }

    private void runCustomPartitionerDemo() {
        System.out.println("\n⚖️ Running Custom Partitioner Demo");
        System.out.println("This solution uses a LoadBalancingPartitioner that:");
        System.out.println("• Detects hot keys automatically");
        System.out.println("• Distributes messages based on partition load");
        System.out.println("• Implements backpressure for overloaded partitions");

        ensureTopicsExist(Arrays.asList("hot-partition-demo-custom"));

        long startTime = System.currentTimeMillis();
        customPartitionerProducer.simulateCustomPartitionerTraffic(messageCount, hotPercentage);
        long endTime = System.currentTimeMillis();

        System.out.println("✅ Custom partitioner demo completed in " + (endTime - startTime) + "ms");
        promptForContinue();
    }

    private void runKeySplittingDemo() {
        System.out.println("\n🔀 Running Key Splitting Solution Demo");
        System.out.println("This solution implements application-level key splitting:");
        System.out.println("• Dynamic sharding for very hot keys");
        System.out.println("• Session-based partitioning");
        System.out.println("• Virtual key splitting");

        List<String> topics = Arrays.asList(
            "hot-partition-demo-split",
            "hot-partition-demo-shard-0",
            "hot-partition-demo-shard-1",
            "hot-partition-demo-shard-2"
        );
        ensureTopicsExist(topics);

        long startTime = System.currentTimeMillis();
        keySplittingProducer.simulateKeySplittingTraffic(messageCount, hotPercentage);
        long endTime = System.currentTimeMillis();

        System.out.println("✅ Key splitting demo completed in " + (endTime - startTime) + "ms");
        promptForContinue();
    }

    private void runAllDemosComparison() {
        System.out.println("\n🚀 Running All Demos for Comparison");
        System.out.println("This will run all solutions sequentially and provide a detailed comparison.");

        System.out.print("This will take a while. Continue? (y/N): ");
        String confirm = scanner.nextLine().trim();
        if (!confirm.toLowerCase().equals("y")) {
            return;
        }

        // Ensure all topics exist
        List<String> allTopics = Arrays.asList(
            "hot-partition-demo",
            "hot-partition-demo-composite",
            "hot-partition-demo-custom",
            "hot-partition-demo-split",
            "hot-partition-demo-shard-0",
            "hot-partition-demo-shard-1",
            "hot-partition-demo-shard-2"
        );
        ensureTopicsExist(allTopics);

        Map<String, Long> executionTimes = new HashMap<>();

        // Run baseline
        System.out.println("\n1/4 Running baseline demo...");
        long startTime = System.currentTimeMillis();
        baselineProducer.simulateHotPartitionTraffic(messageCount, hotPercentage);
        executionTimes.put("Baseline (Problem)", System.currentTimeMillis() - startTime);

        // Run composite key
        System.out.println("\n2/4 Running composite key demo...");
        startTime = System.currentTimeMillis();
        compositeKeyProducer.simulateCompositeKeyTraffic(messageCount, hotPercentage);
        executionTimes.put("Composite Key", System.currentTimeMillis() - startTime);

        // Run custom partitioner
        System.out.println("\n3/4 Running custom partitioner demo...");
        startTime = System.currentTimeMillis();
        customPartitionerProducer.simulateCustomPartitionerTraffic(messageCount, hotPercentage);
        executionTimes.put("Custom Partitioner", System.currentTimeMillis() - startTime);

        // Run key splitting
        System.out.println("\n4/4 Running key splitting demo...");
        startTime = System.currentTimeMillis();
        keySplittingProducer.simulateKeySplittingTraffic(messageCount, hotPercentage);
        executionTimes.put("Key Splitting", System.currentTimeMillis() - startTime);

        // Collect and analyze metrics
        System.out.println("\n📊 Collecting partition metrics...");
        CompletableFuture<Map<String, PartitionMetricsCollector.PartitionMetrics>> future =
                metricsCollector.collectPartitionMetrics(allTopics);

        try {
            Thread.sleep(2000); // Wait for metrics collection
            showComparisonResults(executionTimes);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.err.println("Demo interrupted");
        }

        promptForContinue();
    }

    private void showMetricsAnalysis() {
        System.out.println("\n📊 Partition Metrics Analysis");

        List<String> topics = Arrays.asList(
            "hot-partition-demo",
            "hot-partition-demo-composite",
            "hot-partition-demo-custom",
            "hot-partition-demo-split"
        );

        metricsCollector.printPartitionAnalysis(topics);

        // Create comparison
        Map<String, PartitionMetricsCollector.PartitionAnalysis> analyses = new HashMap<>();
        for (String topic : topics) {
            PartitionMetricsCollector.PartitionAnalysis analysis = metricsCollector.analyzePartitionDistribution(topic);
            if (analysis.totalMessages > 0) {
                String approachName = getApproachName(topic);
                analyses.put(approachName, analysis);
            }
        }

        if (!analyses.isEmpty()) {
            metricsCollector.compareApproaches(analyses);
        }

        promptForContinue();
    }

    private String getApproachName(String topicName) {
        if (topicName.contains("composite")) return "Composite Key";
        if (topicName.contains("custom")) return "Custom Partitioner";
        if (topicName.contains("split")) return "Key Splitting";
        return "Baseline (Problem)";
    }

    private void showComparisonResults(Map<String, Long> executionTimes) {
        System.out.println("\n" + "=".repeat(80));
        System.out.println("EXECUTION TIME COMPARISON");
        System.out.println("=".repeat(80));

        System.out.printf("%-25s %-15s%n", "Approach", "Execution Time (ms)");
        System.out.println("-".repeat(40));

        executionTimes.entrySet().stream()
                .sorted(Map.Entry.comparingByValue())
                .forEach(entry -> System.out.printf("%-25s %-15d%n", entry.getKey(), entry.getValue()));
    }

    private void resetDemoEnvironment() {
        System.out.println("\n🔄 Resetting Demo Environment");
        System.out.print("This will clear all metrics. Continue? (y/N): ");
        String confirm = scanner.nextLine().trim();

        if (confirm.toLowerCase().equals("y")) {
            // Reset metrics collectors
            metricsCollector.close();
            metricsCollector.initialize();
            System.out.println("✅ Demo environment reset complete");
        }

        promptForContinue();
    }

    private void printHelpInfo() {
        System.out.println("\n" + "=".repeat(80));
        System.out.println("📖 HOT PARTITION PROBLEM SOLUTIONS - HELP");
        System.out.println("=".repeat(80));

        System.out.println("\n🔥 THE HOT PARTITION PROBLEM:");
        System.out.println("When certain keys (like popular users) generate disproportionate traffic,");
        System.out.println("they cause some partitions to receive much more data than others,");
        System.out.println("leading to uneven load distribution and performance bottlenecks.");

        System.out.println("\n💡 IMPLEMENTED SOLUTIONS:");

        System.out.println("\n1. COMPOSITE KEY STRATEGY:");
        System.out.println("   • Combines userId with sessionId and time buckets");
        System.out.println("   • Distributes hot user traffic across multiple partitions");
        System.out.println("   • Simple to implement, maintains some ordering");

        System.out.println("\n2. CUSTOM PARTITIONER:");
        System.out.println("   • Intelligent load-aware partitioning");
        System.out.println("   • Detects hot keys automatically");
        System.out.println("   • Routes messages to least loaded partitions");
        System.out.println("   • Implements backpressure mechanisms");

        System.out.println("\n3. APPLICATION-LEVEL KEY SPLITTING:");
        System.out.println("   • Dynamic sharding for very hot keys");
        System.out.println("   • Session-based partitioning");
        System.out.println("   • Virtual key splitting with multiple strategies");
        System.out.println("   • Most flexible but complex to implement");

        System.out.println("\n📊 KEY METRICS:");
        System.out.println("   • Coefficient of Variation (CV): Measures distribution balance (lower is better)");
        System.out.println("   • Hot Partition Detection: Partitions with >25% of total traffic");
        System.out.println("   • Balance Rating: Overall distribution quality assessment");

        System.out.println("\n🚀 GETTING STARTED:");
        System.out.println("   1. Start with option 1 to see the problem");
        System.out.println("   2. Try individual solutions (options 2-4)");
        System.out.println("   3. Run full comparison (option 5)");
        System.out.println("   4. Analyze results (option 6)");

        promptForContinue();
    }

    private void ensureTopicsExist(List<String> topics) {
        try {
            metricsCollector.createTopicsIfNotExist(topics);
        } catch (Exception e) {
            System.err.println("Failed to create topics: " + e.getMessage());
        }
    }

    private void showQueueingTheoryAnalysis() {
        System.out.println("\n🧮 Queueing Theory Analysis");
        System.out.println("Select a topic to analyze:");
        System.out.println("1. Baseline (hot-partition-demo)");
        System.out.println("2. Composite Key (hot-partition-demo-composite)");
        System.out.println("3. Custom Partitioner (hot-partition-demo-custom)");
        System.out.println("4. Key Splitting (hot-partition-demo-split)");
        System.out.println("5. All Topics");

        System.out.print("Select option: ");
        String choice = scanner.nextLine().trim();

        String topicToAnalyze = null;
        boolean analyzeAll = false;

        switch (choice) {
            case "1":
                topicToAnalyze = "hot-partition-demo";
                break;
            case "2":
                topicToAnalyze = "hot-partition-demo-composite";
                break;
            case "3":
                topicToAnalyze = "hot-partition-demo-custom";
                break;
            case "4":
                topicToAnalyze = "hot-partition-demo-split";
                break;
            case "5":
                analyzeAll = true;
                break;
            default:
                System.out.println("Invalid option");
                return;
        }

        long observationWindow = 60000; // 1 minute window

        if (analyzeAll) {
            String[] topics = {
                "hot-partition-demo",
                "hot-partition-demo-composite",
                "hot-partition-demo-custom",
                "hot-partition-demo-split"
            };

            for (String topic : topics) {
                QueueingAnalyzer.QueueingAnalysisResult result =
                    queueingAnalyzer.analyzeTopicPerformance(topic, observationWindow);
                if (!result.partitionAnalyses.isEmpty()) {
                    result.printAnalysis();
                }
            }
        } else {
            QueueingAnalyzer.QueueingAnalysisResult result =
                queueingAnalyzer.analyzeTopicPerformance(topicToAnalyze, observationWindow);
            result.printAnalysis();

            // Show theoretical comparison for hot partition problem
            if ("hot-partition-demo".equals(topicToAnalyze)) {
                showHotPartitionTheoryComparison();
            }
        }

        promptForContinue();
    }

    private void compareSolutionsWithQueueingTheory() {
        System.out.println("\n📊 Comparing Solutions with Queueing Theory");

        Map<String, String> topicToSolution = new HashMap<>();
        topicToSolution.put("hot-partition-demo", "Baseline (Problem)");
        topicToSolution.put("hot-partition-demo-composite", "Composite Key");
        topicToSolution.put("hot-partition-demo-custom", "Custom Partitioner");
        topicToSolution.put("hot-partition-demo-split", "Key Splitting");

        long observationWindow = 60000; // 1 minute

        QueueingAnalyzer.SolutionComparison comparison =
            queueingAnalyzer.compareSolutions(topicToSolution, observationWindow);

        comparison.printComparison();

        promptForContinue();
    }

    private void showHotPartitionTheoryComparison() {
        System.out.println("\n🔬 Theoretical Hot Partition Analysis");

        try {
            // Simulate normal vs hot partition loads
            double normalRate = 200.0;  // messages/second for normal partition
            double hotRate = 800.0;     // messages/second for hot partition
            double consumerThroughput = 1000.0; // messages/second

            HotPartitionAnalysis analysis = QueueingTheoryModel.analyzeHotPartition(
                normalRate, hotRate, consumerThroughput, "kafka");

            analysis.printAnalysis();

            // Show impact of different load levels
            System.out.println("\n📈 Impact of Increasing Hot Partition Load:");
            System.out.printf("%-15s %-15s %-15s %-15s%n", "Load (msg/s)", "Utilization", "Latency (ms)", "Queue Length");
            System.out.println("-".repeat(60));

            double[] loadLevels = {200, 400, 600, 800, 900, 950};
            for (double load : loadLevels) {
                try {
                    QueueingMetrics metrics = QueueingTheoryModel.KafkaPartitionQueue
                        .calculate(load, consumerThroughput, 100, 500);
                    System.out.printf("%-15.0f %-15.1f%% %-15.0f %-15.1f%n",
                                    load, metrics.utilization * 100,
                                    metrics.avgResponseTime * 1000, metrics.avgQueueLength);
                } catch (IllegalArgumentException e) {
                    System.out.printf("%-15.0f %-45s%n", load, "SYSTEM OVERLOADED");
                    break;
                }
            }

            // Calculate optimal number of consumers
            System.out.println("\n💡 Consumer Scaling Recommendations:");
            int optimalConsumers = QueueingTheoryModel.calculateOptimalConsumers(hotRate, 500, 0.8);
            System.out.println("For hot partition load of " + hotRate + " msg/s:");
            System.out.println("Recommended consumers: " + optimalConsumers + " (target utilization: 80%)");

        } catch (Exception e) {
            System.err.println("Error in theoretical analysis: " + e.getMessage());
        }
    }

    private void promptForContinue() {
        System.out.print("\nPress Enter to continue...");
        scanner.nextLine();
    }
}