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
 * Composite Key Producer - Solution 1
 * This producer uses a composite key strategy to distribute messages
 * from hot users across multiple partitions by combining userId with
 * additional attributes like sessionId or timestamp bucket.
 */
@Component
public class CompositeKeyProducer {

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

    public CompositeKeyProducer() {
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

            // Composite key strategy: userId + sessionId + timeBucket
            String compositeKey = createCompositeKey(userId, userActivity.getSessionId());
            String targetTopic = topicName + "-composite";

            kafkaTemplate.send(targetTopic, compositeKey, message).whenComplete((result, ex) -> {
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

    private String createCompositeKey(String userId, String sessionId) {
        // Strategy 1: userId + sessionId
        // This distributes messages from the same user across different partitions
        // based on their session, reducing hot partition concentration
        String baseKey = userId + ":" + sessionId;

        // Strategy 2: Add time bucket for even better distribution
        long timeBucket = System.currentTimeMillis() / 30000; // 30-second buckets
        return baseKey + ":" + timeBucket;
    }

    public void simulateCompositeKeyTraffic(int totalMessages, int hotPercentage) {
        System.out.println("=== Composite Key Producer - Solution Demo ===");
        System.out.println("Using composite keys (userId:sessionId:timeBucket) to distribute hot user traffic");
        System.out.println("Simulating " + totalMessages + " messages with " + hotPercentage + "% from hot user: " + hotUserId);

        int hotMessages = (totalMessages * hotPercentage) / 100;
        int regularMessages = totalMessages - hotMessages;

        // Send hot user messages with different sessions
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

        System.out.println("Composite key strategy: Hot user messages distributed across multiple partitions");
        System.out.println("Key format: userId:sessionId:timeBucket");
    }
}