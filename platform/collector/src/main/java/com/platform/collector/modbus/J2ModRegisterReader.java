package com.platform.collector.modbus;

import com.ghgande.j2mod.modbus.facade.ModbusTCPMaster;
import com.ghgande.j2mod.modbus.procimg.Register;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * 시뮬레이터(S1)가 노출하는 Modbus TCP 서버를 폴링하는 실제 클라이언트.
 * 연결은 매 polling 틱마다 새로 열고 닫는다 — 1초 주기에서는 비용이 미미하고,
 * 연결이 끊긴 채로 방치되어 다음 틱들이 전부 실패하는 상황을 피할 수 있다.
 */
@Component
public class J2ModRegisterReader implements RegisterReader {

    private final String host;
    private final int port;

    public J2ModRegisterReader(
            @Value("${collector.modbus.host}") String host,
            @Value("${collector.modbus.port}") int port) {
        this.host = host;
        this.port = port;
    }

    @Override
    public int[] readHoldingRegisters(int unitId, int count) throws Exception {
        ModbusTCPMaster master = new ModbusTCPMaster(host, port);
        try {
            master.connect();
            Register[] registers = master.readMultipleRegisters(unitId, 0, count);
            int[] values = new int[registers.length];
            for (int i = 0; i < registers.length; i++) {
                values[i] = registers[i].getValue();
            }
            return values;
        } finally {
            master.disconnect();
        }
    }
}
