package com.platform.collector.kafka;

public final class KafkaTopics {
    public static final String RAW = "readings.raw";
    public static final String DEAD_LETTER = "readings.dead-letter";

    private KafkaTopics() {
    }
}
