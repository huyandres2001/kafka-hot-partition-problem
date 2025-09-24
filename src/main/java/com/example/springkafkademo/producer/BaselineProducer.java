package com.example.springkafkademo.producer;

import com.example.springkafkademo.model.UserActivity;
import com.example.springkafkademo.monitoring.PartitionMetricsCollector;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Baseline producer that demonstrates the hot partition problem.
 * This producer uses user ID as the partition key, causing one user
 * to dominate traffic and create a hot partition.
 */
@Component
public class BaselineProducer {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private PartitionMetricsCollector metricsCollector;

    @Value("${demo.topic.name}")
    private String topicName;

    @Value("${demo.hot-user}")
    private String hotUserId;

    private final ObjectMapper objectMapper;
    private final Random random = new Random();
    private final AtomicLong messageCounter = new AtomicLong(0);

    private final String[] activities = {
        "page_view", "click", "purchase", "login", "logout", "search", "add_to_cart", "remove_from_cart"
    };

    public BaselineProducer() {
        this.objectMapper = new ObjectMapper();
        this.objectMapper.registerModule(new JavaTimeModule());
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

            // Using userId as partition key - this creates hot partition problem
            kafkaTemplate.send(topicName, userId, message).whenComplete((result, ex) -> {
                if (ex == null && result != null) {
                    int partition = result.getRecordMetadata().partition();
                    metricsCollector.recordMessage(topicName, partition);
                } else if (ex != null) {
                    System.err.println("Failed to send message: " + ex.getMessage());
                }
            });

        } catch (JsonProcessingException e) {
            throw new RuntimeException("Error serializing user activity", e);
        }
    }

    public void simulateHotPartitionTraffic(int totalMessages, int hotPercentage) {
        System.out.println("=== Baseline Producer - Hot Partition Problem Demo ===");
        System.out.println("Simulating " + totalMessages + " messages with " + hotPercentage + "% going to hot user: " + hotUserId);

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

        System.out.println("Sent " + hotMessages + " messages for hot user and " + regularMessages + " for regular users");
    }
}