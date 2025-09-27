package com.example.springkafkademo.queueing;

/**
 * Queueing Theory Models for Kafka Partition Latency Analysis
 *
 * This class implements various queueing theory models to calculate
 * expected latency and performance metrics for Kafka partitions.
 *
 * Models implemented:
 * - M/M/1: Single server queue (single consumer per partition)
 * - M/M/c: Multi-server queue (multiple consumers per partition)
 * - M/G/1: Single server with general service time distribution
 */
public class QueueingTheoryModel {

    /**
     * M/M/1 Queue Model - Single Consumer per Partition
     *
     * Assumptions:
     * - Poisson arrival process (exponential inter-arrival times)
     * - Exponential service times
     * - Single server (one consumer per partition)
     * - Infinite queue capacity
     * - FIFO discipline
     */
    public static class MM1Queue {

        public static QueueingMetrics calculate(double arrivalRate, double serviceRate) {
            if (arrivalRate >= serviceRate) {
                throw new IllegalArgumentException("System is unstable: arrival rate ≥ service rate");
            }

            double utilization = arrivalRate / serviceRate;
            double avgQueueLength = (utilization * utilization) / (1 - utilization);
            double avgSystemLength = utilization / (1 - utilization);
            double avgWaitTime = avgQueueLength / arrivalRate;
            double avgResponseTime = avgSystemLength / arrivalRate;

            return new QueueingMetrics(
                utilization,
                avgQueueLength,
                avgSystemLength,
                avgWaitTime,
                avgResponseTime,
                "M/M/1"
            );
        }
    }

    /**
     * M/M/c Queue Model - Multiple Consumers per Partition
     *
     * More complex but handles scenarios where multiple consumers
     * can process messages from the same partition (through consumer groups)
     */
    public static class MMcQueue {

        public static QueueingMetrics calculate(double arrivalRate, double serviceRate, int numServers) {
            if (arrivalRate >= numServers * serviceRate) {
                throw new IllegalArgumentException("System is unstable: arrival rate ≥ total service capacity");
            }

            double rho = arrivalRate / serviceRate;
            double utilization = rho / numServers;

            // Calculate P0 (probability of empty system)
            double p0 = calculateP0(rho, numServers);

            // Average number in queue
            double avgQueueLength = (Math.pow(rho, numServers + 1) * p0) /
                                   (factorial(numServers) * Math.pow(1 - utilization, 2));

            // Average number in system
            double avgSystemLength = avgQueueLength + rho;

            // Average wait time in queue
            double avgWaitTime = avgQueueLength / arrivalRate;

            // Average response time
            double avgResponseTime = avgSystemLength / arrivalRate;

            return new QueueingMetrics(
                utilization,
                avgQueueLength,
                avgSystemLength,
                avgWaitTime,
                avgResponseTime,
                "M/M/" + numServers
            );
        }

        private static double calculateP0(double rho, int c) {
            double sum = 0;

            // Sum from k=0 to c-1
            for (int k = 0; k < c; k++) {
                sum += Math.pow(rho, k) / factorial(k);
            }

            // Add the last term
            double lastTerm = Math.pow(rho, c) / (factorial(c) * (1 - rho/c));
            sum += lastTerm;

            return 1.0 / sum;
        }

        private static double factorial(int n) {
            if (n <= 1) return 1;
            double result = 1;
            for (int i = 2; i <= n; i++) {
                result *= i;
            }
            return result;
        }
    }

    /**
     * M/G/1 Queue Model - General Service Time Distribution
     *
     * Uses Pollaczek-Khinchine formula for more realistic service times
     */
    public static class MG1Queue {

        public static QueueingMetrics calculate(double arrivalRate, double serviceRate,
                                              double serviceVariance) {
            if (arrivalRate >= serviceRate) {
                throw new IllegalArgumentException("System is unstable: arrival rate ≥ service rate");
            }

            double utilization = arrivalRate / serviceRate;
            double serviceMean = 1.0 / serviceRate;
            double coefficientOfVariation = Math.sqrt(serviceVariance) / serviceMean;

            // Pollaczek-Khinchine formula
            double avgQueueLength = (utilization * utilization * (1 + coefficientOfVariation * coefficientOfVariation)) /
                                   (2 * (1 - utilization));

            double avgSystemLength = avgQueueLength + utilization;
            double avgWaitTime = avgQueueLength / arrivalRate;
            double avgResponseTime = avgSystemLength / arrivalRate;

            return new QueueingMetrics(
                utilization,
                avgQueueLength,
                avgSystemLength,
                avgWaitTime,
                avgResponseTime,
                "M/G/1 (CV=" + String.format("%.2f", coefficientOfVariation) + ")"
            );
        }
    }

    /**
     * Kafka-Specific Queue Model
     *
     * Models Kafka partition as a queue with specific characteristics:
     * - Batch processing capabilities
     * - Configurable fetch intervals
     * - Consumer lag considerations
     */
    public static class KafkaPartitionQueue {

        public static QueueingMetrics calculate(double messageRate, double consumerThroughput,
                                              int batchSize, double fetchIntervalMs) {

            // Adjust service rate for batching
            double effectiveServiceRate = consumerThroughput;
            if (batchSize > 1) {
                // Batching reduces overhead, increasing effective throughput
                double batchingEfficiency = Math.min(1.5, 1.0 + (batchSize - 1) * 0.1);
                effectiveServiceRate *= batchingEfficiency;
            }

            // Add fetch interval latency
            double fetchLatencySeconds = fetchIntervalMs / 1000.0;

            if (messageRate >= effectiveServiceRate) {
                throw new IllegalArgumentException("Kafka partition overloaded: message rate ≥ consumer throughput");
            }

            double utilization = messageRate / effectiveServiceRate;

            // Use M/M/1 model as base, then add Kafka-specific latencies
            QueueingMetrics baseMetrics = MM1Queue.calculate(messageRate, effectiveServiceRate);

            // Add fetch interval to response time
            double kafkaResponseTime = baseMetrics.avgResponseTime + fetchLatencySeconds;
            double kafkaWaitTime = baseMetrics.avgWaitTime + fetchLatencySeconds;

            return new QueueingMetrics(
                utilization,
                baseMetrics.avgQueueLength,
                baseMetrics.avgSystemLength,
                kafkaWaitTime,
                kafkaResponseTime,
                "Kafka Partition (batch=" + batchSize + ", fetch=" + fetchIntervalMs + "ms)"
            );
        }
    }

    /**
     * Hot Partition Analysis
     *
     * Compares normal vs hot partition performance using queueing theory
     */
    public static HotPartitionAnalysis analyzeHotPartition(
            double normalPartitionRate, double hotPartitionRate,
            double consumerThroughput, String model) {

        QueueingMetrics normalMetrics;
        QueueingMetrics hotMetrics;

        switch (model.toLowerCase()) {
            case "mm1":
                normalMetrics = MM1Queue.calculate(normalPartitionRate, consumerThroughput);
                hotMetrics = MM1Queue.calculate(hotPartitionRate, consumerThroughput);
                break;
            case "kafka":
                normalMetrics = KafkaPartitionQueue.calculate(normalPartitionRate, consumerThroughput, 100, 500);
                hotMetrics = KafkaPartitionQueue.calculate(hotPartitionRate, consumerThroughput, 100, 500);
                break;
            default:
                throw new IllegalArgumentException("Unsupported model: " + model);
        }

        return new HotPartitionAnalysis(normalMetrics, hotMetrics);
    }

    /**
     * Calculate optimal number of consumers for a given load
     */
    public static int calculateOptimalConsumers(double arrivalRate, double serviceRate,
                                               double targetUtilization) {
        int numConsumers = 1;
        double utilization;

        do {
            utilization = arrivalRate / (numConsumers * serviceRate);
            if (utilization <= targetUtilization) {
                break;
            }
            numConsumers++;
        } while (numConsumers <= 10); // Reasonable upper limit

        return numConsumers;
    }
}

