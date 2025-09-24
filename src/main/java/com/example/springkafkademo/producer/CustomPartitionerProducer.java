package com.example.springkafkademo.producer;

import com.example.springkafkademo.model.UserActivity;
import com.example.springkafkademo.monitoring.PartitionMetricsCollector;
import com.example.springkafkademo.partitioner.LoadBalancingPartitioner;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Custom Partitioner Producer - Solution 2
 * This producer uses a custom LoadBalancingPartitioner that intelligently
 * distributes messages based on partition load and hot key detection.
 */
@Component
public class CustomPartitionerProducer {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${demo.topic.name}")
    private String topicName;

    @Value("${demo.hot-user}")
    private String hotUserId;

    @Autowired
    private PartitionMetricsCollector metricsCollector;

    private KafkaTemplate<String, String> customKafkaTemplate;
    private LoadBalancingPartitioner partitioner;

    private final ObjectMapper objectMapper;
    private final Random random = new Random();
    private final AtomicLong messageCounter = new AtomicLong(0);

    private final String[] activities = {
        "page_view", "click", "purchase", "login", "logout", "search", "add_to_cart", "remove_from_cart"
    };

    public CustomPartitionerProducer() {
        this.objectMapper = new ObjectMapper();
        this.objectMapper.registerModule(new JavaTimeModule());
    }

    @PostConstruct
    public void initializeCustomProducer() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");
        props.put(ProducerConfig.PARTITIONER_CLASS_CONFIG, LoadBalancingPartitioner.class.getName());

        // Additional configurations for better performance and reliability
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 10);
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 33554432);

        ProducerFactory<String, String> producerFactory = new DefaultKafkaProducerFactory<>(props);
        this.customKafkaTemplate = new KafkaTemplate<>(producerFactory);
        this.partitioner = new LoadBalancingPartitioner();
        this.partitioner.configure(props);
    }

    public void sendMessage(String userId, String activity) {
        try {
            UserActivity userActivity = new UserActivity(
                userId,
                activity,
                LocalDateTime.now(),
                "session-" + random.nextInt(1000),
                "device-" + random.nextInt(100),
                messageCounter.incrementAndGet()
            );

            String message = objectMapper.writeValueAsString(userActivity);
            String targetTopic = topicName + "-custom";

            // Send message using custom partitioner
            customKafkaTemplate.send(targetTopic, userId, message).whenComplete((result, ex) -> {
                if (ex == null && result != null) {
                    int partition = result.getRecordMetadata().partition();
                    metricsCollector.recordMessage(targetTopic, partition);
                } else if (ex != null) {
                    System.err.println("Failed to send message: " + ex.getMessage());
                }
            });

        } catch (JsonProcessingException e) {
            throw new RuntimeException("Error serializing user activity", e);
        }
    }

    public void simulateCustomPartitionerTraffic(int totalMessages, int hotPercentage) {
        System.out.println("=== Custom Partitioner Producer - Solution Demo ===");
        System.out.println("Using LoadBalancingPartitioner with hot key detection and load balancing");
        System.out.println("Simulating " + totalMessages + " messages with " + hotPercentage + "% from hot user: " + hotUserId);

        int hotMessages = (totalMessages * hotPercentage) / 100;
        int regularMessages = totalMessages - hotMessages;

        // Send hot user messages
        for (int i = 0; i < hotMessages; i++) {
            String activity = activities[random.nextInt(activities.length)];
            sendMessage(hotUserId, activity);
        }

        // Send regular user messages
        for (int i = 0; i < regularMessages; i++) {
            String userId = "user-" + random.nextInt(1000);
            String activity = activities[random.nextInt(activities.length)];
            sendMessage(userId, activity);
        }

        System.out.println("Custom partitioner: Messages distributed based on partition load");
        printPartitionStats();
    }

    private void printPartitionStats() {
        if (partitioner != null) {
            Map<String, Long> stats = partitioner.getPartitionStats(topicName + "-custom", 8);
            System.out.println("Partition distribution:");
            stats.forEach((partition, count) ->
                System.out.println("  " + partition + ": " + count + " messages"));
        }
    }

    public LoadBalancingPartitioner getPartitioner() {
        return partitioner;
    }
}