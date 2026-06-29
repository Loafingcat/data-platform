package com.platform.collector.reading;

import com.platform.collector.contract.Asset;
import com.platform.collector.contract.ContractRegistry;
import com.platform.collector.contract.MetricSpec;
import org.springframework.stereotype.Component;

import java.time.Instant;

/**
 * 입구 스키마 검증 — 절대 규칙 2. Modbus에서 읽은 원본 정수 레지스터를 데이터 계약(MetricSpec)으로
 * 디코딩·검증한다. 계약을 통과하지 못하면 레코드를 버리지 않고 Violation으로 반환해
 * 호출자(ModbusPoller)가 dead-letter로 보내도록 한다.
 */
@Component
public class ReadingValidator {

    private final ContractRegistry registry;

    public ReadingValidator(ContractRegistry registry) {
        this.registry = registry;
    }

    public ValidationResult validate(
            Asset asset, String metric, int rawValue, Instant eventTime, Instant ingestTime) {
        MetricSpec spec = registry.metric(metric);
        if (spec == null) {
            return ValidationResult.violation(
                    "unknown metric '" + metric + "' — not in data contract");
        }

        double value = spec.decode(rawValue);
        if (!spec.isInRange(value)) {
            return ValidationResult.violation(String.format(
                    "metric '%s' value %.4f outside contract range (%.4f, %.4f)",
                    metric, value, spec.rangeLo(), spec.rangeHi()));
        }

        Reading reading = new Reading(
                asset.assetId(), asset.assetType(), metric, value, spec.unit(),
                eventTime, ingestTime, "ok");
        return ValidationResult.ok(reading);
    }
}
