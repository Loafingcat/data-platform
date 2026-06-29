package com.platform.collector.modbus;

/**
 * Modbus 전송 계층을 추상화한다 — ModbusPoller가 실제 j2mod 클라이언트(J2ModRegisterReader)와
 * 테스트용 가짜 구현(스키마 위반을 의도적으로 재현하는 FakeRegisterReader)을 동일하게 다루게 한다.
 */
public interface RegisterReader {

    /** unitId(설비)의 holding register를 offset 0부터 count개 읽는다. 16비트 unsigned 값. */
    int[] readHoldingRegisters(int unitId, int count) throws Exception;
}
