package com.platform.collector.pipeline;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.platform.collector.contract.ContractRegistry;
import com.platform.collector.kafka.KafkaTopics;
import com.platform.collector.reading.ReadingValidator;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 이 머신의 Docker Desktop이 Testcontainers의 named-pipe 프로토콜과 호환되지 않아
 * ModbusPollerIntegrationTest(Testcontainers)가 로컬에서 Docker 환경을 찾지 못한다
 * (docker-java가 npipe로부터 빈 Info 응답을 받음 — Linux CI에서는 재현되지 않는 로컬 환경 문제).
 * 같은 검증을 `docker compose up -d kafka`로 띄운 실제 브로커에 대해 수동으로 한 번 돌려
 * ModbusPoller 로직 자체는 올바름을 확인하기 위한 테스트. 기본은 비활성화 — 로컬에 compose
 * kafka가 떠 있을 때만 @Disabled를 지우고 수동 실행한다.
 */
@Disabled("docker-compose kafka가 떠 있을 때만 수동 실행 - 평소 CI/빌드에서는 건너뜀")
class ManualVerificationAgainstComposeKafkaTest {

    private static final String BOOTSTRAP_SERVERS = "localhost:9094";

    @Test
    void validReadingsGoToRawTopicAndViolationGoesToDeadLetterWithAccurateCounts() {
        ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());

        Map<String, Object> producerProps = Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        KafkaTemplate<String, String> kafkaTemplate =
                new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(producerProps));

        Properties consumerProps = new Properties();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "manual-verify-" + UUID.randomUUID());
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps);
        consumer.subscribe(List.of(KafkaTopics.RAW, KafkaTopics.DEAD_LETTER));

        ContractRegistry registry = new ContractRegistry();
        ReadingValidator validator = new ReadingValidator(registry);
        FakeRegisterReader fakeReader = new FakeRegisterReader(Map.of(
                1, new int[]{2200, 1500, 300},
                2, new int[]{2150, 1400, 280},
                3, new int[]{1500, 65535, 200},
                4, new int[]{1480, 500, 210},
                5, new int[]{100, 600, 500}
        ));
        ModbusPoller poller = new ModbusPoller(
                registry, fakeReader, validator, kafkaTemplate, objectMapper, new SimpleMeterRegistry());
        poller.poll();

        List<ConsumerRecord<String, String>> raw = new ArrayList<>();
        List<ConsumerRecord<String, String>> deadLetter = new ArrayList<>();
        long deadline = System.currentTimeMillis() + Duration.ofSeconds(10).toMillis();
        while (raw.size() + deadLetter.size() < 15 && System.currentTimeMillis() < deadline) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
            for (ConsumerRecord<String, String> record : records) {
                if (record.topic().equals(KafkaTopics.RAW)) {
                    raw.add(record);
                } else {
                    deadLetter.add(record);
                }
            }
        }
        consumer.close();

        assertThat(raw).hasSize(14);
        assertThat(deadLetter).hasSize(1);
        assertThat(poller.successCount()).isEqualTo(14);
        assertThat(poller.deadLetterCount()).isEqualTo(1);

        JsonNode deadLetterPayload = readTree(objectMapper, deadLetter.get(0).value());
        assertThat(deadLetterPayload.get("assetId").asText()).isEqualTo("motor-01");
        assertThat(deadLetterPayload.get("reason").asText()).contains("outside contract range");
    }

    private static JsonNode readTree(ObjectMapper mapper, String json) {
        try {
            return mapper.readTree(json);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
