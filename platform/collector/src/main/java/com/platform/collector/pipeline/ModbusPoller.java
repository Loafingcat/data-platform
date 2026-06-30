package com.platform.collector.pipeline;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.platform.collector.contract.Asset;
import com.platform.collector.contract.ContractRegistry;
import com.platform.collector.kafka.KafkaTopics;
import com.platform.collector.modbus.RegisterReader;
import com.platform.collector.reading.DeadLetterRecord;
import com.platform.collector.reading.ReadingValidator;
import com.platform.collector.reading.ValidationResult;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 1초마다(기본값) 모든 Asset을 polling해 Kafka로 적재한다 — 절대 규칙 1/2 핵심 경로.
 *
 * eventTime은 폴링 요청을 보내기 직전 시각(센서값이 샘플링된 시점에 가장 가까운 근사),
 * ingestTime은 검증을 마치고 Kafka로 보내기 직전 시각이다. Modbus 프로토콜 자체에는
 * 타임스탬프가 없어 둘 다 수집기가 만들어내지만, 필드를 분리해두면 이후 폴링 지연이나
 * 메시지 적체로 두 값이 벌어지는 경우를 그대로 관측할 수 있다.
 *
 * Modbus 통신 실패(장비 unreachable 등)는 스키마 위반이 아니라 가용성 문제이므로
 * dead-letter로 보내지 않고 별도의 pollFailureCount로만 집계하고 다음 틱에서 재시도한다.
 */
@Component
public class ModbusPoller {

    private static final Logger log = LoggerFactory.getLogger(ModbusPoller.class);

    private final ContractRegistry registry;
    private final RegisterReader registerReader;
    private final ReadingValidator validator;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    private final AtomicLong successCount = new AtomicLong();
    private final AtomicLong deadLetterCount = new AtomicLong();
    private final AtomicLong pollFailureCount = new AtomicLong();

    // S8: 위 AtomicLong은 그대로 두고(테스트가 참조), Micrometer Counter/Gauge로 같은 값을
    // Prometheus에 노출한다. Counter 자체를 누적 카운터의 진실 공급원으로 바꾸지 않은 이유는
    // 기존 단위/통합 테스트가 successCount()/deadLetterCount() 접근자를 그대로 쓰고 있어서다.
    private final Counter successCounter;
    private final Counter deadLetterCounter;
    private final Counter pollFailureCounter;
    // "수집 lag" — 마지막으로 성공 폴링한 레코드의 eventTime이 지금으로부터 얼마나 지났는지(초).
    // 컬렉터가 멈추거나 Modbus 응답이 막히면 이 값이 계속 커지므로, "수집이 살아있는지"의
    // 신호로 쓴다(TPS=0과 달리, 폴링 자체가 안 일어나는 상황도 잡아낸다).
    private final AtomicLong lastEventEpochMs = new AtomicLong(System.currentTimeMillis());

    public ModbusPoller(
            ContractRegistry registry,
            RegisterReader registerReader,
            ReadingValidator validator,
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            MeterRegistry meterRegistry) {
        this.registry = registry;
        this.registerReader = registerReader;
        this.validator = validator;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;

        this.successCounter = Counter.builder("collector_readings_total")
                .tag("result", "success")
                .description("수집기가 Kafka readings.raw로 보낸 정상 레코드 수")
                .register(meterRegistry);
        this.deadLetterCounter = Counter.builder("collector_readings_total")
                .tag("result", "dead_letter")
                .description("스키마/범위 위반으로 dead-letter로 격리된 레코드 수")
                .register(meterRegistry);
        this.pollFailureCounter = Counter.builder("collector_readings_total")
                .tag("result", "poll_failure")
                .description("Modbus 통신 실패로 폴링 자체가 실패한 횟수")
                .register(meterRegistry);
        meterRegistry.gauge(
                "collector_last_event_age_seconds",
                lastEventEpochMs,
                v -> (System.currentTimeMillis() - v.get()) / 1000.0);
    }

    @Scheduled(fixedRateString = "${collector.poll-interval-ms:1000}")
    public void poll() {
        for (Asset asset : registry.assets()) {
            pollAsset(asset);
        }
    }

    void pollAsset(Asset asset) {
        Instant eventTime = Instant.now();
        int[] rawValues;
        try {
            rawValues = registerReader.readHoldingRegisters(asset.unitId(), asset.metrics().size());
        } catch (Exception e) {
            pollFailureCount.incrementAndGet();
            pollFailureCounter.increment();
            log.warn("modbus poll failed for asset {} (unit {}): {}", asset.assetId(), asset.unitId(), e.toString());
            return;
        }

        List<String> metrics = asset.metrics();
        for (int i = 0; i < metrics.size(); i++) {
            handleOneMetric(asset, metrics.get(i), rawValues[i], eventTime);
        }
    }

    private void handleOneMetric(Asset asset, String metric, int rawValue, Instant eventTime) {
        Instant ingestTime = Instant.now();
        ValidationResult result = validator.validate(asset, metric, rawValue, eventTime, ingestTime);

        if (result instanceof ValidationResult.Valid valid) {
            publish(KafkaTopics.RAW, asset.assetId(), valid.reading());
            successCount.incrementAndGet();
            successCounter.increment();
            lastEventEpochMs.set(eventTime.toEpochMilli());
        } else if (result instanceof ValidationResult.Violation violation) {
            DeadLetterRecord record = new DeadLetterRecord(
                    asset.assetId(), metric, rawValue, violation.reason(), eventTime, ingestTime);
            publish(KafkaTopics.DEAD_LETTER, asset.assetId(), record);
            deadLetterCount.incrementAndGet();
            deadLetterCounter.increment();
            log.warn("dead-letter: asset={} metric={} raw={} reason={}",
                    asset.assetId(), metric, rawValue, violation.reason());
        }
    }

    private void publish(String topic, String key, Object payload) {
        try {
            kafkaTemplate.send(topic, key, objectMapper.writeValueAsString(payload));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("failed to serialize payload for topic " + topic, e);
        }
    }

    public long successCount() {
        return successCount.get();
    }

    public long deadLetterCount() {
        return deadLetterCount.get();
    }

    public long pollFailureCount() {
        return pollFailureCount.get();
    }
}
