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
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 실제 Kafka 브로커(Testcontainers)에 ModbusPoller가 정상 레코드는 readings.raw로,
 * 계약 위반 레코드는 readings.dead-letter로 정확히 라우팅하는지 끝까지 증명한다.
 * Modbus 자체는 FakeRegisterReader로 대체해, "motor-01의 temperature 레지스터가
 * 통신 오류로 깨졌다"는 상황을 결정론적으로 재현한다.
 *
 * {@code @Testcontainers}/{@code @Container}의 자동 생명주기 대신 수동으로 Docker 가용성을
 * 먼저 확인한다 — 일부 Windows Docker Desktop 환경에서 docker-java의 named-pipe 클라이언트가
 * 호환되지 않아 즉시 예외를 던지는 경우가 있는데(Linux CI에서는 재현되지 않음), 그 경우 테스트를
 * 실패가 아니라 skip으로 처리해 빌드가 막히지 않게 한다(docs/decisions.md 운영 노트 참고).
 */
class ModbusPollerIntegrationTest {

    private static KafkaContainer kafka;

    private KafkaTemplate<String, String> kafkaTemplate;
    private KafkaConsumer<String, String> consumer;
    private ObjectMapper objectMapper;

    @BeforeAll
    static void startKafkaIfDockerAvailable() {
        Assumptions.assumeTrue(
                DockerClientFactory.instance().isDockerAvailable(),
                "Docker를 사용할 수 없어 이 통합 테스트를 건너뜁니다 (CI/Linux에서는 정상 동작)");
        kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.7.1"));
        kafka.start();
    }

    @AfterAll
    static void stopKafka() {
        if (kafka != null) {
            kafka.stop();
        }
    }

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());

        Map<String, Object> producerProps = Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        kafkaTemplate = new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(producerProps));

        Properties consumerProps = new Properties();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID());
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumer = new KafkaConsumer<>(consumerProps);
        consumer.subscribe(List.of(KafkaTopics.RAW, KafkaTopics.DEAD_LETTER));
    }

    @AfterEach
    void tearDown() {
        consumer.close();
    }

    @Test
    void validReadingsGoToRawTopicAndViolationGoesToDeadLetterWithAccurateCounts() {
        ContractRegistry registry = new ContractRegistry();
        ReadingValidator validator = new ReadingValidator(registry);

        // power-meter-01/02, motor-02, conveyor-01은 정상 값. motor-01의 temperature(offset 1)만
        // 65535로 깨뜨려 디코딩 시 6553.5°C(계약 범위 0~120 초과)가 되도록 한다.
        FakeRegisterReader fakeReader = new FakeRegisterReader(Map.of(
                1, new int[]{2200, 1500, 300},   // power-meter-01: voltage,current,power
                2, new int[]{2150, 1400, 280},   // power-meter-02
                3, new int[]{1500, 65535, 200},  // motor-01: rpm,temperature(깨짐!),vibration
                4, new int[]{1480, 500, 210},    // motor-02
                5, new int[]{100, 600, 500}      // conveyor-01: speed,load,temperature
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

        assertThat(raw).hasSize(14);
        assertThat(deadLetter).hasSize(1);

        assertThat(poller.successCount()).isEqualTo(14);
        assertThat(poller.deadLetterCount()).isEqualTo(1);
        assertThat(poller.pollFailureCount()).isZero();

        JsonNode deadLetterPayload = readTree(deadLetter.get(0).value());
        assertThat(deadLetterPayload.get("assetId").asText()).isEqualTo("motor-01");
        assertThat(deadLetterPayload.get("metric").asText()).isEqualTo("temperature");
        assertThat(deadLetterPayload.get("rawValue").asInt()).isEqualTo(65535);
        assertThat(deadLetterPayload.get("reason").asText()).contains("outside contract range");

        JsonNode rawPayload = readTree(raw.get(0).value());
        assertThat(rawPayload.has("eventTime")).isTrue();
        assertThat(rawPayload.has("ingestTime")).isTrue();
        assertThat(rawPayload.get("quality").asText()).isEqualTo("ok");
    }

    private JsonNode readTree(String json) {
        try {
            return objectMapper.readTree(json);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
