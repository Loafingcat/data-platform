package com.platform.collector.reading;

/** 검증 결과 — 정상 Reading 또는 위반 사유, 둘 중 하나. */
public sealed interface ValidationResult {

    record Valid(Reading reading) implements ValidationResult {
    }

    record Violation(String reason) implements ValidationResult {
    }

    static ValidationResult ok(Reading reading) {
        return new Valid(reading);
    }

    static ValidationResult violation(String reason) {
        return new Violation(reason);
    }
}
