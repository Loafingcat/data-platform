package com.platform.collector.contract;

/**
 * Metric 하나의 데이터 계약: 단위, Modbus 레지스터 스케일, 유효 범위.
 * contracts/schema/metrics.json에서 로드되며, Python의 MetricSpec과 동일한 값을 담는다.
 */
public record MetricSpec(String name, String unit, int scale, double rangeLo, double rangeHi) {

    public double decode(int raw) {
        return raw / (double) scale;
    }

    public double resolution() {
        return 1.0 / scale;
    }

    public boolean isInRange(double value) {
        return value >= rangeLo && value <= rangeHi;
    }
}
