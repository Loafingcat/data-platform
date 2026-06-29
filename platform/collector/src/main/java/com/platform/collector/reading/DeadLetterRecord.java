package com.platform.collector.reading;

import java.time.Instant;

/**
 * 데이터 계약을 위반한 레코드 — 버리지 않고 격리(dead-letter)한다(절대 규칙 2).
 * rawValue는 원본 Modbus 레지스터 값(디코딩 전)을 그대로 보존해, 위반 원인을 재현/추적할 수 있게 한다.
 */
public record DeadLetterRecord(
        String assetId,
        String metric,
        int rawValue,
        String reason,
        Instant eventTime,
        Instant ingestTime) {
}
