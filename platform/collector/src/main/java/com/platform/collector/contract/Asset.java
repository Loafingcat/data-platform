package com.platform.collector.contract;

import java.util.List;

/**
 * 설비 1대. unitId는 Modbus TCP의 slave/unit identifier. metrics는 이 설비가
 * 내보내는 Metric의 Modbus 레지스터 상 순서(offset)이기도 하다.
 * contracts/schema/assets.json에서 로드된다.
 */
public record Asset(String assetId, String assetType, int unitId, List<String> metrics) {
}
