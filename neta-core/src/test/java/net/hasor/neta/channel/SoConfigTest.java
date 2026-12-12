/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.channel.transport.tcp.TcpSoConfig;
import net.hasor.neta.channel.transport.udp.UdpProvider;
import net.hasor.neta.channel.transport.udp.UdpSoConfig;
import org.junit.jupiter.api.Test;

/**
 * Tests for transport configuration factories and common {@link SoConfig} settings.
 * @author test
 */
public class SoConfigTest {

    @Test
    public void tcpFactory() {
        TcpSoConfig cfg = TcpProvider.newConfig();
        assert cfg != null;
        assert StringUtils.equals("TCP", cfg.getProtocol());
    }

    @Test
    public void udpFactory() {
        UdpSoConfig cfg = UdpProvider.newConfig();
        assert cfg != null;
        assert StringUtils.equals("UDP", cfg.getProtocol());
    }

    @Test
    public void slotSizeDefaults() {
        TcpSoConfig cfg = TcpProvider.newConfig();
        assert cfg.getRcvSlotSize() == -1;
        assert cfg.getSndSlotSize() == -1;
    }

    @Test
    public void slotSizeSetters() {
        TcpSoConfig cfg = TcpProvider.newConfig();
        cfg.setRcvSlotSize(100);
        cfg.setSndSlotSize(200);
        assert cfg.getRcvSlotSize() == 100;
        assert cfg.getSndSlotSize() == 200;
    }

    @Test
    public void suspendDefaultFalse() {
        TcpSoConfig cfg = TcpProvider.newConfig();
        assert !cfg.isSuspend();
        cfg.setSuspend(true);
        assert cfg.isSuspend();
    }

    @Test
    public void socketBufferSizes() {
        TcpSoConfig cfg = TcpProvider.newConfig();
        assert cfg.getSoRcvBuf() == null;
        assert cfg.getSoSndBuf() == null;

        cfg.setSoBufSize(4096, 8192);
        assert cfg.getSoRcvBuf() == 4096;
        assert cfg.getSoSndBuf() == 8192;

        cfg.setSoRcvBuf(1024);
        assert cfg.getSoRcvBuf() == 1024;
        cfg.setSoSndBuf(2048);
        assert cfg.getSoSndBuf() == 2048;
    }

    @Test
    public void timeoutSettings() {
        TcpSoConfig cfg = TcpProvider.newConfig();
        assert cfg.getSoReadTimeoutMs() == -1;
        assert cfg.getSoWriteTimeoutMs() == -1;

        cfg.setSoReadTimeoutMs(1000);
        cfg.setSoWriteTimeoutMs(2000);
        assert cfg.getSoReadTimeoutMs() == 1000;
        assert cfg.getSoWriteTimeoutMs() == 2000;
    }

    @Test
    public void connectTimeout() {
        TcpSoConfig cfg = TcpProvider.newConfig();
        assert cfg.getConnectTimeoutMs() == 10000;

        cfg.setConnectTimeoutMs(5000);
        assert cfg.getConnectTimeoutMs() == 5000;
    }
}
