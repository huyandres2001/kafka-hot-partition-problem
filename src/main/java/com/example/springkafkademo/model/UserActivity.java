package com.example.springkafkademo.model;

import java.time.LocalDateTime;

public class UserActivity {
    private String userId;
    private String activity;
    private LocalDateTime timestamp;
    private String sessionId;
    private String deviceId;
    private long messageId;

    public UserActivity() {
    }

    public UserActivity(String userId, String activity, LocalDateTime timestamp,
                       String sessionId, String deviceId, long messageId) {
        this.userId = userId;
        this.activity = activity;
        this.timestamp = timestamp;
        this.sessionId = sessionId;
        this.deviceId = deviceId;
        this.messageId = messageId;
    }

    public String getUserId() {
        return userId;
    }

    public void setUserId(String userId) {
        this.userId = userId;
    }

    public String getActivity() {
        return activity;
    }

    public void setActivity(String activity) {
        this.activity = activity;
    }

    public LocalDateTime getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(LocalDateTime timestamp) {
        this.timestamp = timestamp;
    }

    public String getSessionId() {
        return sessionId;
    }

    public void setSessionId(String sessionId) {
        this.sessionId = sessionId;
    }

    public String getDeviceId() {
        return deviceId;
    }

    public void setDeviceId(String deviceId) {
        this.deviceId = deviceId;
    }

    public long getMessageId() {
        return messageId;
    }

    public void setMessageId(long messageId) {
        this.messageId = messageId;
    }

    @Override
    public String toString() {
        return "UserActivity{" +
                "userId='" + userId + '\'' +
                ", activity='" + activity + '\'' +
                ", timestamp=" + timestamp +
                ", sessionId='" + sessionId + '\'' +
                ", deviceId='" + deviceId + '\'' +
                ", messageId=" + messageId +
                '}';
    }
}