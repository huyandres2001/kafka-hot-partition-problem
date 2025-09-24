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
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Key Splitting Producer - Solution 3
 * This producer implements application-level key splitting by:
 * 1. Detecting hot keys based on traffic patterns
 * 2. Splitting hot keys into multiple virtual keys
 * 3. Using dynamic sharding across multiple topics
 * 4. Implementing session-based partitioning
 */
@Component
public class KeySplittingProducer {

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

    // Hot key detection and splitting
    private final Map<String, AtomicLong> keyTrafficCount = new HashMap<>();
    private final Map<String, Integer> hotKeyShards = new HashMap<>();
    private static final int HOT_KEY_THRESHOLD = 50;
    private static final int MAX_SHARDS = 4;

    private final String[] activities = {
        "page_view", "click", "purchase", "login", "logout", "search", "add_to_cart", "remove_from_cart"
    };

    public KeySplittingProducer() {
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

            // Apply key splitting strategy
            KeySplittingResult splitResult = applySplittingStrategy(userId, userActivity);

            kafkaTemplate.send(splitResult.topic, splitResult.key, message).whenComplete((result, ex) -> {
                if (ex == null && result != null) {
                    int partition = result.getRecordMetadata().partition();
                    metricsCollector.recordMessage(splitResult.topic, partition);
                } else if (ex != null) {
                    System.err.println("Failed to send message: " + ex.getMessage());
                }
            });

        } catch (JsonProcessingException e) {
            throw new RuntimeException("Error serializing user activity", e);
        }
    }

    private KeySplittingResult applySplittingStrategy(String userId, UserActivity activity) {
        // Track key traffic for hot key detection
        keyTrafficCount.computeIfAbsent(userId, k -> new AtomicLong(0)).incrementAndGet();
        long currentCount = keyTrafficCount.get(userId).get();

        // Detect if key is hot
        if (currentCount > HOT_KEY_THRESHOLD) {
            return handleHotKey(userId, activity);
        } else {
            return handleRegularKey(userId, activity);
        }
    }

    private KeySplittingResult handleHotKey(String userId, UserActivity activity) {
        System.out.println("Hot key detected: " + userId + " (count: " +
                          keyTrafficCount.get(userId).get() + ")");

        // Strategy 1: Dynamic Sharding
        if (shouldUseDynamicSharding(userId)) {
            return applyDynamicSharding(userId, activity);
        }

        // Strategy 2: Session-Based Partitioning
        if (shouldUseSessionPartitioning(userId)) {
            return applySessionBasedPartitioning(userId, activity);
        }

        // Strategy 3: Virtual Key Splitting
        return applyVirtualKeySplitting(userId, activity);
    }

    private KeySplittingResult handleRegularKey(String userId, UserActivity activity) {
        return new KeySplittingResult(topicName + "-split", userId, "regular");
    }

    private boolean shouldUseDynamicSharding(String userId) {
        long count = keyTrafficCount.get(userId).get();
        return count > HOT_KEY_THRESHOLD * 2; // Very hot keys get their own topics
    }

    private boolean shouldUseSessionPartitioning(String userId) {
        // Use session partitioning for moderately hot keys
        return true; // Default strategy for hot keys
    }

    private KeySplittingResult applyDynamicSharding(String userId, UserActivity activity) {
        // Create dedicated topic for extremely hot users
        String shardedTopic = topicName + "-shard-" + Math.abs(userId.hashCode() % 3);
        String shardedKey = userId + "-shard-" + random.nextInt(MAX_SHARDS);

        return new KeySplittingResult(shardedTopic, shardedKey, "dynamic-shard");
    }

    private KeySplittingResult applySessionBasedPartitioning(String userId, UserActivity activity) {
        // Group by session and time window instead of just userId
        String timeWindow = String.valueOf(System.currentTimeMillis() / 60000); // 1-minute windows
        String sessionBasedKey = activity.getSessionId() + ":" + timeWindow;

        return new KeySplittingResult(topicName + "-split", sessionBasedKey, "session-based");
    }

    private KeySplittingResult applyVirtualKeySplitting(String userId, UserActivity activity) {
        // Split hot key into multiple virtual keys
        int shardCount = hotKeyShards.getOrDefault(userId, 1);
        if (shardCount < MAX_SHARDS) {
            shardCount = Math.min(shardCount + 1, MAX_SHARDS);
            hotKeyShards.put(userId, shardCount);
        }

        int shardId = random.nextInt(shardCount);
        String virtualKey = userId + "-virtual-" + shardId;

        return new KeySplittingResult(topicName + "-split", virtualKey, "virtual-split");
    }

    public void simulateKeySplittingTraffic(int totalMessages, int hotPercentage) {
        System.out.println("=== Key Splitting Producer - Solution Demo ===");
        System.out.println("Using application-level key splitting with multiple strategies:");
        System.out.println("1. Dynamic Sharding - Separate topics for very hot keys");
        System.out.println("2. Session-Based Partitioning - Group by session and time window");
        System.out.println("3. Virtual Key Splitting - Split hot keys into virtual keys");
        System.out.println("Simulating " + totalMessages + " messages with " + hotPercentage + "% from hot user: " + hotUserId);

        int hotMessages = (totalMessages * hotPercentage) / 100;
        int regularMessages = totalMessages - hotMessages;

        Map<String, Integer> strategyCount = new HashMap<>();

        // Send hot user messages
        for (int i = 0; i < hotMessages; i++) {
            String activity = activities[random.nextInt(activities.length)];
            sendMessage(hotUserId, activity);

            // Track strategy usage for reporting
            if (i % 50 == 0) {
                reportSplittingStrategies();
            }
        }

        // Send regular user messages
        for (int i = 0; i < regularMessages; i++) {
            String userId = "user-" + random.nextInt(1000);
            String activity = activities[random.nextInt(activities.length)];
            sendMessage(userId, activity);
        }

        System.out.println("Key splitting completed. Final strategy distribution:");
        reportFinalStats();
    }

    private void reportSplittingStrategies() {
        System.out.println("Current hot key shards: " + hotKeyShards);
    }

    private void reportFinalStats() {
        System.out.println("Hot key traffic counts:");
        keyTrafficCount.entrySet().stream()
                .filter(entry -> entry.getValue().get() > HOT_KEY_THRESHOLD)
                .forEach(entry -> System.out.println("  " + entry.getKey() + ": " + entry.getValue().get() + " messages"));

        System.out.println("Hot key shard assignments:");
        hotKeyShards.forEach((key, shards) ->
                System.out.println("  " + key + ": " + shards + " shards"));
    }

    // Helper class to represent splitting result
    private static class KeySplittingResult {
        final String topic;
        final String key;
        final String strategy;

        KeySplittingResult(String topic, String key, String strategy) {
            this.topic = topic;
            this.key = key;
            this.strategy = strategy;
        }
    }

    // Getters for monitoring
    public Map<String, AtomicLong> getKeyTrafficCount() {
        return new HashMap<>(keyTrafficCount);
    }

    public Map<String, Integer> getHotKeyShards() {
        return new HashMap<>(hotKeyShards);
    }
}