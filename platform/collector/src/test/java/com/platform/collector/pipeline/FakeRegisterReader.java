package com.platform.collector.pipeline;

import com.platform.collector.modbus.RegisterReader;

import java.util.Map;

/**
 * 실제 Modbus 장비 없이 ModbusPoller를 테스트하기 위한 가짜 레지스터 소스.
 * unitId별로 미리 정해둔 레지스터 값을 돌려준다 — 그중 하나는 디코딩하면 계약 범위를
 * 벗어나도록 일부러 깨뜨려서, dead-letter 경로가 실제로 동작하는지 재현한다.
 */
class FakeRegisterReader implements RegisterReader {

    private final Map<Integer, int[]> registersByUnitId;

    FakeRegisterReader(Map<Integer, int[]> registersByUnitId) {
        this.registersByUnitId = registersByUnitId;
    }

    @Override
    public int[] readHoldingRegisters(int unitId, int count) {
        int[] values = registersByUnitId.get(unitId);
        if (values == null || values.length != count) {
            throw new IllegalStateException("no canned registers for unit " + unitId);
        }
        return values;
    }
}
