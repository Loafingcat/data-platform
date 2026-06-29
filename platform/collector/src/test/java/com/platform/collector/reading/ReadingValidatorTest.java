package com.platform.collector.reading;

import com.platform.collector.contract.Asset;
import com.platform.collector.contract.ContractRegistry;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ReadingValidatorTest {

    private final ContractRegistry registry = new ContractRegistry();
    private final ReadingValidator validator = new ReadingValidator(registry);
    private final Asset powerMeter = new Asset(
            "power-meter-01", "power_meter", 1, List.of("voltage", "current", "power"));

    @Test
    void validRegisterValuePassesValidation() {
        // 220.0V를 ×10 스케일로 인코딩한 원본 레지스터 값
        ValidationResult result = validator.validate(powerMeter, "voltage", 2200, Instant.now(), Instant.now());

        assertThat(result).isInstanceOf(ValidationResult.Valid.class);
        Reading reading = ((ValidationResult.Valid) result).reading();
        assertThat(reading.value()).isEqualTo(220.0);
        assertThat(reading.unit()).isEqualTo("V");
        assertThat(reading.quality()).isEqualTo("ok");
    }

    @Test
    void outOfRangeDecodedValueIsRejectedAsViolation() {
        // 65535 → 6553.5V, voltage 계약 범위(180~260)를 한참 벗어난다 (통신 오류로 깨진 레지스터 모사)
        ValidationResult result = validator.validate(powerMeter, "voltage", 65535, Instant.now(), Instant.now());

        assertThat(result).isInstanceOf(ValidationResult.Violation.class);
        assertThat(((ValidationResult.Violation) result).reason()).contains("voltage").contains("outside contract range");
    }

    @Test
    void unknownMetricIsRejectedAsViolation() {
        ValidationResult result = validator.validate(powerMeter, "pressure", 100, Instant.now(), Instant.now());

        assertThat(result).isInstanceOf(ValidationResult.Violation.class);
        assertThat(((ValidationResult.Violation) result).reason()).contains("unknown metric");
    }
}
