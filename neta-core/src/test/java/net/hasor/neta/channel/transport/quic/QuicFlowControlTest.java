/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.util.HashMap;
import java.util.Map;
import net.hasor.neta.channel.transport.quic.parameter.QuicTransportParameterReader;
import net.hasor.neta.channel.transport.quic.tls.QuicTlsEngine;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

/**
 * QuicFlowControl 单元测试 — RFC 9000 §4 流量控制 / §19.9 MAX_DATA / §19.10 MAX_STREAM_DATA。
 * <p>
 * 因 {@link QuicFlowControl} 是包私有类，测试必须位于同包
 * {@code net.hasor.neta.channel.quic} 下。
 * <p>
 * 测试项（FC-1 ~ FC-11）：
 * <ul>
 *   <li>FC-1 : 连接级数据在限额内正常接收（onConnectionDataReceived → true）</li>
 *   <li>FC-2 : 累计接收超出 MAX_DATA → 返回 false（违规检测）</li>
 *   <li>FC-3 : 流级数据在限额内（validateStreamData → true）</li>
 *   <li>FC-4 : 流级数据超出 MAX_STREAM_DATA → 返回 false</li>
 *   <li>FC-5 : 接收量低于 50% 时不扩展连接窗口（返回 -1）</li>
 *   <li>FC-6 : 接收量达 50% 时扩展连接窗口（返回新 MAX_DATA = 旧 × 2）</li>
 *   <li>FC-7 : 流级窗口不足 50% 不扩展（返回 -1）</li>
 *   <li>FC-8 : 流级窗口达 50% 时扩展（返回 streamMaxData × 2）</li>
 *   <li>FC-9 : buildMaxDataFrame 帧类型字节 = 0x10，小值完整帧验证</li>
 *   <li>FC-10: buildMaxStreamDataFrame 帧类型字节 = 0x11，小值完整帧验证</li>
 *   <li>FC-11: getters 与 updateConnectionMaxData（仅允许增大）</li>
 * </ul>
 */
public class QuicFlowControlTest {

    // ── FC-1: 连接级接收在限额内 ──────────────────────────────────────────
    @Test
    public void handshakeEncodesInitialLimitsCapturedForEachConnection() throws Exception {
        QuicSoConfig config = new QuicSoConfig();
        setLimits(config, 0);
        QuicTlsEngine client = QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), config, null, true);
        setLimits(config, 64);
        QuicTlsEngine server = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), config, null);
        setLimits(config, 16384);
        assertTrue(server.processClientHello(client.generateClientHello()));
        assertInitialLimits(server.getPeerTransportParams(), false, 0);
        assertTrue(client.processServerHello(server.getServerHelloBytes()));
        assertTrue(client.processServerHandshakeMessages(server.getHandshakeBytes()));
        assertInitialLimits(client.getPeerTransportParams(), true, 64);
    }

    private static void setLimits(QuicSoConfig config, long base) {
        config.setTpInitialFrameMaxData(base).setTpInitialMaxStreamDataBidiLocal(base + 1).setTpInitialMaxStreamDataBidiRemote(base + 2).setTpInitialMaxStreamDataUni(base + 3).setTpInitialMaxStreamsBidi(base + 4).setTpInitialMaxStreamsUni(base + 5).setTpMaxIdleTimeout(base + 6).setTpInitialDatagramFrameMaxData(base + 7).setDisableDatagram(base == 0);
    }

    private static void assertInitialLimits(byte[] encoded, boolean fromServer, long base) {
        QuicTransportParameterReader reader = new QuicTransportParameterReader(encoded, fromServer);
        Map<Integer, Long> limits = new HashMap<>();
        while (reader.hasNext()) {
            reader.next();
            if (reader.getType() == 0x01 || reader.getType() >= 0x04 && reader.getType() <= 0x09 || reader.getType() == 0x20) {
                limits.put(reader.getType(), reader.getIntegerValue());
            }
        }
        Map<Integer, Long> expected = new HashMap<>(Map.of(1, base + 6, 4, base, 5, base + 1, 6, base + 2, 7, base + 3, 8, base + 4, 9, base + 5));
        if (base != 0) {
            expected.put(0x20, base + 7);
        }
        assertEquals(expected, limits);
    }

    @Test
    public void testConnectionDataWithinLimit() {
        QuicFlowControl fc = new QuicFlowControl(1000L);
        assertTrue(fc.onConnectionDataReceived(100L), "100 B received, limit=1000: within limit");
        assertEquals(100L, fc.getConnectionBytesReceived(), "connectionBytesReceived should be 100");
        assertEquals(1000L, fc.getConnectionMaxData(), "connectionMaxData unchanged");
    }

    // ── FC-2: 累计超出 MAX_DATA → 违规 ────────────────────────────────────
    @Test
    public void testConnectionDataViolation() {
        QuicFlowControl fc = new QuicFlowControl(1000L);
        assertTrue(fc.onConnectionDataReceived(600L), "600 B: within limit");
        assertFalse(fc.onConnectionDataReceived(500L), "600+500=1100 B: exceeds MAX_DATA(1000) → violation");
        assertEquals(1100L, fc.getConnectionBytesReceived(), "total received = 1100 (violation recorded)");
    }

    // ── FC-3: 流级数据在限额内 ────────────────────────────────────────────
    @Test
    public void testValidateStreamDataValid() {
        QuicFlowControl fc = new QuicFlowControl(10000L);
        // offset=100, length=200 → totalStreamBytes=300 ≤ streamMaxData=500 → valid
        assertTrue(fc.validateStreamData(100L, 200L, 500L), "offset+length=300 ≤ streamMaxData=500: valid");
        // Boundary: offset+length == streamMaxData
        assertTrue(fc.validateStreamData(0L, 500L, 500L), "offset+length == streamMaxData: valid (boundary)");
    }

    // ── FC-4: 流级数据超出 MAX_STREAM_DATA → 违规 ─────────────────────────
    @Test
    public void testValidateStreamDataViolation() {
        QuicFlowControl fc = new QuicFlowControl(10000L);
        // offset=400, length=200 → totalStreamBytes=600 > streamMaxData=500 → violation
        assertFalse(fc.validateStreamData(400L, 200L, 500L), "offset+length=600 > streamMaxData=500: violation");
        // Zero limit edge-case: any non-zero data violates
        assertFalse(fc.validateStreamData(0L, 1L, 0L), "streamMaxData=0: any data is a violation");
    }

    // ── FC-5: 接收量低于 50% 时不自动扩展连接窗口 ────────────────────────
    @Test
    public void testConnectionWindowNoExpansionBelow50Pct() {
        QuicFlowControl fc = new QuicFlowControl(1000L);
        fc.onConnectionDataReceived(400L);  // 400/1000 = 40% < 50%

        assertEquals(-1L, fc.shouldExpandConnectionWindow(), "below 50%: shouldExpandConnectionWindow returns -1");
        assertEquals(1000L, fc.getConnectionMaxData(), "connectionMaxData should be unchanged");
    }

    // ── FC-6: 接收量达 50% 时自动扩展连接窗口 ────────────────────────────
    @Test
    public void testConnectionWindowExpandAt50Pct() {
        QuicFlowControl fc = new QuicFlowControl(1000L);
        fc.onConnectionDataReceived(500L);  // 500/1000 = 50% >= 50%
        long newMax = fc.shouldExpandConnectionWindow();
        assertEquals(2000L, newMax, "at 50%: new MAX_DATA = 1000 × 2 = 2000");
        assertEquals(2000L, fc.getConnectionMaxData(), "getConnectionMaxData() updated to 2000");
    }

    // ── FC-7: 流级窗口低于 50% 不扩展 ────────────────────────────────────
    @Test
    public void testStreamWindowNoExpansionBelow50Pct() {
        QuicFlowControl fc = new QuicFlowControl(10000L);
        // streamBytesReceived=400, streamMaxData=1000 → 40% < 50% → -1
        assertEquals(-1L, fc.shouldExpandStreamWindow(400L, 1000L), "stream below 50%: shouldExpandStreamWindow returns -1");
    }

    // ── FC-8: 流级窗口达 50% 时扩展 ──────────────────────────────────────
    @Test
    public void testStreamWindowExpandAt50Pct() {
        QuicFlowControl fc = new QuicFlowControl(10000L);
        // streamBytesReceived=500, streamMaxData=1000 → 50% >= 50% → 2000
        long newMax = fc.shouldExpandStreamWindow(500L, 1000L);
        assertEquals(2000L, newMax, "stream at 50%: new limit = 1000 × 2 = 2000");

        // Zero limit: returns -1 (guard against divide-by-zero)
        assertEquals(-1L, fc.shouldExpandStreamWindow(100L, 0L), "streamMaxData=0: returns -1");
    }

    // ── FC-9: buildMaxDataFrame 帧格式（RFC 9000 §19.9） ──────────────────
    @Test
    public void testBuildMaxDataFrame() {
        // MAX_DATA type = 0x10 (single VarInt byte, 16 < 64)
        // For maxData=0: VarInt(0) = [0x00]; full frame = [0x10, 0x00]
        byte[] frame = QuicFlowControl.buildMaxDataFrame(0L);
        assertEquals(2, frame.length, "MAX_DATA frame for maxData=0: length=2");
        assertEquals(0x10, frame[0] & 0xFF, "first byte is frame type 0x10");
        assertEquals(0x00, frame[1] & 0xFF, "second byte encodes maxData=0 as VarInt [0x00]");

        // For maxData=32 (< 64 → single VarInt byte): frame = [0x10, 0x20]
        byte[] frame32 = QuicFlowControl.buildMaxDataFrame(32L);
        assertEquals(0x10, frame32[0] & 0xFF, "MAX_DATA(32): frame type byte");
        assertEquals(0x20, frame32[1] & 0xFF, "MAX_DATA(32): value byte = 0x20");

        // Frame must always start with type 0x10 regardless of value
        byte[] frameLarge = QuicFlowControl.buildMaxDataFrame(16383L); // max 2-byte VarInt value
        assertEquals(0x10, frameLarge[0] & 0xFF, "large maxData: type byte still 0x10");
        assertTrue(frameLarge.length > 2, "large maxData: frame length > 2");
    }

    // ── FC-10: buildMaxStreamDataFrame 帧格式（RFC 9000 §19.10） ───────────
    @Test
    public void testBuildMaxStreamDataFrame() {
        // MAX_STREAM_DATA type = 0x11
        // For streamId=1, maxStreamData=0: frame = [0x11, 0x01, 0x00]
        byte[] frame = QuicFlowControl.buildMaxStreamDataFrame(1L, 0L);
        assertEquals(3, frame.length, "MAX_STREAM_DATA frame: length=3 for small ids+limit");
        assertEquals(0x11, frame[0] & 0xFF, "first byte is frame type 0x11");
        assertEquals(0x01, frame[1] & 0xFF, "second byte encodes streamId=1 as VarInt [0x01]");
        assertEquals(0x00, frame[2] & 0xFF, "third byte encodes maxStreamData=0 as VarInt [0x00]");

        // Verify via round-trip: type byte, streamId byte, limit byte for streamId=0, limit=63
        byte[] frame2 = QuicFlowControl.buildMaxStreamDataFrame(0L, 63L);
        assertEquals(0x11, frame2[0] & 0xFF, "type byte = 0x11");
        assertEquals(0x00, frame2[1] & 0xFF, "streamId=0 encoded as [0x00]");
        assertEquals(0x3f, frame2[2] & 0xFF, "limit=63 encoded as [0x3f] (max 1-byte VarInt)");
    }

    // ── FC-11: getter 与 updateConnectionMaxData ──────────────────────────
    @Test
    public void testGettersAndUpdateMaxData() {
        QuicFlowControl fc = new QuicFlowControl(1000L);
        assertEquals(1000L, fc.getConnectionMaxData(), "getConnectionMaxData() = 1000");
        assertEquals(0L, fc.getConnectionBytesReceived(), "getConnectionBytesReceived() = 0 initially");

        fc.onConnectionDataReceived(200L);
        assertEquals(200L, fc.getConnectionBytesReceived(), "after receiving 200: getConnectionBytesReceived() = 200");

        // updateConnectionMaxData only goes up (max semantics)
        fc.updateConnectionMaxData(2000L);
        assertEquals(2000L, fc.getConnectionMaxData(), "update to larger value: maxData = 2000");

        fc.updateConnectionMaxData(500L); // attempt to shrink
        assertEquals(2000L, fc.getConnectionMaxData(), "attempt to shrink: maxData stays at 2000 (max semantics)");
    }
}
