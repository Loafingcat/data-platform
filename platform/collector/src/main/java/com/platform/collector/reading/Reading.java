package com.platform.collector.reading;

import java.time.Instant;

/**
 * 계측 레코드 1점 — Python contracts.Reading과 동일한 필드 구조.
 * eventTime/ingestTime을 분리해 저장한다(절대 규칙 3).
 */
public record Reading(
        String assetId,
        String assetType,
        String metric,
        double value,
        String unit,
        Instant eventTime,
        Instant ingestTime,
        String quality) {
}
