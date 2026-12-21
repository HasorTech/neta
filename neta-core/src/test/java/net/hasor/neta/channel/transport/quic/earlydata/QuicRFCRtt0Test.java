/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic.earlydata;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.security.SecureRandom;
import net.hasor.neta.channel.AbstractSoTest;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.QuicSimplyTlsClient;
import net.hasor.neta.channel.transport.quic.QuicSoConfig;
import net.hasor.neta.channel.transport.quic.QuicTlsTestSupport;
import net.hasor.neta.channel.transport.quic.peer.QuicSimplyClient;
import net.hasor.neta.codec.ssl.SslCertConfig;
import org.junit.jupiter.api.Test;

/** Transport regressions for rejecting unaccepted early packets and retaining private plaintext operation. */
public class QuicRFCRtt0Test extends AbstractSoTest {

    /** 创建启用 TLS 的 QuicSoConfig（使用测试 PEM 证书，与 QuicRFCStreamTest 保持一致）。 */
    private static QuicSoConfig quicTlsConfig() throws Exception {
        QuicSoConfig config = quicConfig();
        SslCertConfig sslConfig = QuicTlsTestSupport.serverConfig();
        config.setSslConfig(sslConfig);
        return config;
    }

    /** 生成指定长度的随机字节数组。 */
    private static byte[] randomBytes(int len) {
        byte[] b = new byte[len];
        new SecureRandom().nextBytes(b);
        return b;
    }

    /**
     * 构造一个合法格式的 0-RTT Long Header 包（类型位 = 0x01）。
     * <p>
     * 使用 {@link QuicSimplyClient#buildRawLongHeaderPacket} 并传入 packetType=0x01：
     * <pre>
     *   first byte 高 2 位 = 11 (Long Header)
     *   bits 5–4           = 01 → 0-RTT 类型
     *   first byte         = 0xC0 | 0x10 | (pnLen-1) = 0xD0（pn=0 时）
     * </pre>
     * 服务端 {@code QuicPacket.parseLongHeader} 可将首字节正确解析为 TYPE_0RTT=0x01。
     */
    private static byte[] buildZeroRttPacket(byte[] dcid, byte[] scid, long pn, byte[] payload) {
        // packetType=0x01 → 0-RTT Long Header；无 token 字段（与 Initial 不同）
        return QuicSimplyClient.buildRawLongHeaderPacket(0x01, QuicSimplyClient.QUIC_V1, dcid, scid, new byte[0], pn, payload);
    }

    @Test
    public void testServerDiscardsZeroRttWithoutActiveHandshake() throws Throwable {
        NetManager neta = new NetManager(globalConf());
        var listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
            /* no handler needed */
        }, quicConfig());
        var address = (InetSocketAddress) listener.getLocalAddr();

        // ── 1. 构造并发送 0-RTT 包（DCID 从未存在于服务端任何 map 中） ────────
        byte[] unknownDcid = randomBytes(QuicSimplyClient.DEFAULT_CID_LEN);
        byte[] scid = randomBytes(QuicSimplyClient.DEFAULT_CID_LEN);
        byte[] payload = QuicSimplyClient.buildPingBytes(); // 任意合法帧内容

        byte[] zeroRttPkt = buildZeroRttPacket(unknownDcid, scid, 0L, payload);

        DatagramSocket rawSock = new DatagramSocket();
        rawSock.setSoTimeout(500);
        try {
            rawSock.send(new DatagramPacket(zeroRttPkt, zeroRttPkt.length, address));

            // ── 2. 服务端应无任何 UDP 响应 ───────────────────────────────────────
            byte[] buf = new byte[65535];
            DatagramPacket response = new DatagramPacket(buf, buf.length);
            boolean gotResponse = false;

            try {
                rawSock.receive(response);
                gotResponse = true;
            } catch (java.net.SocketTimeoutException expected) {
                // 预期：服务端静默丢弃，无 UDP 响应
            }
            assert !gotResponse : "Server must silently discard 0-RTT packet with no active handshake (no response expected)";
        } finally {
            rawSock.close();
        }

        // ── 3. 验证服务端仍然可用：正常明文握手应成功 ────────────────────────────
        try (QuicSimplyClient verifyClient = new QuicSimplyClient(address)) {
            verifyClient.handshake();
            assert verifyClient.getRemoteCid() != null : "Server must remain operational after discarding stray 0-RTT packet";
        }

        neta.shutdown();
    }

    @Test
    public void testServerIgnoresUnacceptedEarlyPackets() throws Throwable {
        NetManager neta = new NetManager(globalConf());
        var listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
            /* no handler needed */
        }, quicTlsConfig());
        var address = (InetSocketAddress) listener.getLocalAddr();

        // Initial 与 0-RTT 包必须使用同一 DCID，
        // 才能让 0-RTT 在服务端 handshakeMap 中路由到同一握手条目
        byte[] sharedDcid = randomBytes(QuicSimplyClient.DEFAULT_CID_LEN);
        byte[] scid = randomBytes(QuicSimplyClient.DEFAULT_CID_LEN);

        DatagramSocket rawSock = new DatagramSocket();
        rawSock.setSoTimeout(300);
        try {
            // ── 1. 发送明文 Initial → 在服务端 handshakeMap 建立握手条目 ─────────
            //    payload 使用垃圾内容，AEAD 解密将失败，handshake 条目保留在 map 中
            byte[] cryptoFrame = QuicSimplyClient.buildCryptoFrame(0, new byte[8]);
            byte[] initialPkt = QuicSimplyClient.buildRawLongHeaderPacket(QuicSimplyClient.TYPE_INITIAL, QuicSimplyClient.QUIC_V1, sharedDcid, scid, new byte[0], 0L, cryptoFrame);
            rawSock.send(new DatagramPacket(initialPkt, initialPkt.length, address));

            // ── 2. 等待服务端处理 Initial 并将握手条目写入 handshakeMap ────────────
            Thread.sleep(150);

            // ── 3. 用相同 DCID 发送 7 个 0-RTT 包 ────────────────────────────────
            byte[] pingPayload = QuicSimplyClient.buildPingBytes();
            for (int i = 0; i < 7; i++) {
                byte[] zeroRttPkt = buildZeroRttPacket(sharedDcid, scid, i + 1, pingPayload);
                rawSock.send(new DatagramPacket(zeroRttPkt, zeroRttPkt.length, address));
            }

            // ── 4. 等待服务端处理所有 0-RTT 包 ──────────────────────────────────
            Thread.sleep(150);

            // ── 5. 验证服务端对 0-RTT 包无任何 UDP 响应 ─────────────────────────
            byte[] buf = new byte[65535];
            DatagramPacket response = new DatagramPacket(buf, buf.length);
            boolean gotUnexpectedResponse = false;

            try {
                rawSock.receive(response);
                gotUnexpectedResponse = true;
            } catch (java.net.SocketTimeoutException expected) {

            }
            assert !gotUnexpectedResponse : "Server must not send any UDP response for unaccepted 0-RTT packets during TLS handshake";

        } finally {
            rawSock.close();
        }

        // ── 6. 验证服务端仍然可用：新的合法 TLS 连接应握手成功 ──────────────────
        SslCertConfig clientSslCfg = QuicTlsTestSupport.clientConfig();
        try (QuicSimplyTlsClient tlsClient = new QuicSimplyTlsClient(address, clientSslCfg)) {
            tlsClient.handshake();
            assert tlsClient.isEstablished() : "TLS server must still accept new connections after rejecting 0-RTT packets";
        }

        neta.shutdown();
    }

    @Test
    public void testServerIgnoresBurstOfEarlyPackets() throws Throwable {
        NetManager neta = new NetManager(globalConf());
        var listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
            /* no handler needed */
        }, quicTlsConfig());
        var address = (InetSocketAddress) listener.getLocalAddr();

        byte[] sharedDcid = randomBytes(QuicSimplyClient.DEFAULT_CID_LEN);
        byte[] scid = randomBytes(QuicSimplyClient.DEFAULT_CID_LEN);

        DatagramSocket rawSock = new DatagramSocket();
        rawSock.setSoTimeout(300);
        try {
            // ── 1. 发送 plaintext Initial → 建立 handshakeMap 条目 ──────────────
            byte[] cryptoFrame = QuicSimplyClient.buildCryptoFrame(0, new byte[8]);
            byte[] initialPkt = QuicSimplyClient.buildRawLongHeaderPacket(QuicSimplyClient.TYPE_INITIAL, QuicSimplyClient.QUIC_V1, sharedDcid, scid, new byte[0], 0L, cryptoFrame);
            rawSock.send(new DatagramPacket(initialPkt, initialPkt.length, address));
            Thread.sleep(150);

            byte[] pingPayload = QuicSimplyClient.buildPingBytes();
            for (int i = 0; i < 70; i++) {
                byte[] zeroRttPkt = buildZeroRttPacket(sharedDcid, scid, i + 1, pingPayload);
                rawSock.send(new DatagramPacket(zeroRttPkt, zeroRttPkt.length, address));
            }

            // ── 3. 等待服务端完成处理 ────────────────────────────────────────────
            Thread.sleep(300);

            // ── 4. 验证服务端未对任何 0-RTT 包发送 UDP 响应 ─────────────────────
            byte[] buf = new byte[65535];
            DatagramPacket response = new DatagramPacket(buf, buf.length);
            boolean gotUnexpected = false;

            try {
                rawSock.receive(response);
                gotUnexpected = true;
            } catch (java.net.SocketTimeoutException expected) {
                // 预期：buffer full 仅记录日志，不发 UDP 响应
            }
            assert !gotUnexpected : "Server must not send any error response for a burst of unaccepted 0-RTT packets";

        } finally {
            rawSock.close();
        }

        // ── 5. 服务端仍然可用 ─────────────────────────────────────────────────
        SslCertConfig clientSslCfg = QuicTlsTestSupport.clientConfig();
        try (QuicSimplyTlsClient tlsClient = new QuicSimplyTlsClient(address, clientSslCfg)) {
            tlsClient.handshake();
            assert tlsClient.isEstablished() : "TLS server must remain functional after a burst of unaccepted 0-RTT packets";
        }

        neta.shutdown();
    }

    @Test
    public void testServerIgnores0RttWhenTlsDisabled() throws Throwable {
        NetManager neta = new NetManager(globalConf());
        var listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
            /* no handler needed */
        }, quicConfig());
        var address = (InetSocketAddress) listener.getLocalAddr();

        // ── 1. 完成明文握手，获取服务端 CID ─────────────────────────────────
        byte[] serverCid;
        try (QuicSimplyClient client = new QuicSimplyClient(address)) {
            client.handshake();
            serverCid = client.getRemoteCid(); // 服务端 localCid，即 connectionMap 中的 key
            assert serverCid != null : "Plaintext handshake must succeed";

            // ── 2. 以服务端 CID 为 DCID 发送 3 个 0-RTT 包 ─────────────────────
            byte[] scid = randomBytes(QuicSimplyClient.DEFAULT_CID_LEN);
            byte[] payload = QuicSimplyClient.buildPingBytes();
            DatagramSocket rawSock = new DatagramSocket();
            rawSock.setSoTimeout(400);
            try {
                for (int i = 0; i < 3; i++) {
                    byte[] zeroRttPkt = buildZeroRttPacket(serverCid, scid, i, payload);
                    rawSock.send(new DatagramPacket(zeroRttPkt, zeroRttPkt.length, address));
                }
                Thread.sleep(150);

                // ── 3. 验证服务端对 0-RTT 包无任何 UDP 响应 ────────────────────────
                byte[] buf = new byte[65535];
                DatagramPacket response = new DatagramPacket(buf, buf.length);
                boolean gotResponse = false;

                try {
                    rawSock.receive(response);
                    gotResponse = true;
                } catch (java.net.SocketTimeoutException expected) {
                    // 预期：!isSslEnabled() 分支仅记录日志，不回复任何 UDP 包
                }
                assert !gotResponse : "Server must silently discard 0-RTT when TLS is disabled (no UDP response expected)";
            } finally {
                rawSock.close();
            }

            // ── 4. 验证已建立的连接仍然可用（发送一个 1-RTT PING） ───────────────
            client.sendPing(); // 不抛异常即通过
        }

        // ── 5. 验证服务端整体健壮性：仍可接受新的明文握手 ───────────────────────
        try (QuicSimplyClient newClient = new QuicSimplyClient(address)) {
            newClient.handshake();
            assert newClient.getRemoteCid() != null : "Server must remain operational after discarding 0-RTT packets (TLS disabled)";
        }

        neta.shutdown();
    }

    @Test
    public void testHandshakeCompletesAfterRejectedEarlyPackets() throws Throwable {
        NetManager neta = new NetManager(globalConf());
        var listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
            /* no handler */
        }, quicTlsConfig());
        var address = (InetSocketAddress) listener.getLocalAddr();

        SslCertConfig clientSslCfg = QuicTlsTestSupport.clientConfig();
        try (QuicSimplyTlsClient tlsClient = new QuicSimplyTlsClient(address, clientSslCfg)) {
            // ── 1. Phase 1：为客户端洼生 InitialKeys，发送 ClientHello，接收 ServerHello ─
            tlsClient.handshakePhase1();

            // ── 2. 在握手状态中注入 4 个 TYPE_0RTT PING 包 ───────────────────────
            byte[] scid = tlsClient.getLocalCid();
            byte[] dcid = tlsClient.getRemoteCid(); // 服务端 SCID，ServerHello 后更新
            byte[] pingPayload = QuicSimplyClient.buildPingBytes();
            DatagramSocket rawSock = tlsClient.getSocket();

            for (int i = 0; i < 4; i++) {
                byte[] zeroRttPkt = buildZeroRttPacket(dcid, scid, i, pingPayload);
                rawSock.send(new DatagramPacket(zeroRttPkt, zeroRttPkt.length, address));
            }
            Thread.sleep(120);

            tlsClient.handshakePhase2();

            // ── 4. 验证握手成功 ────────────────────────────────────────────────────
            assert tlsClient.isEstablished() : "TLS connection must be established after receiving unaccepted early packets";

            tlsClient.sendPing();
        }

        neta.shutdown();
    }

    @Test
    public void testHandshakeCompletesAfterDuplicateEarlyPackets() throws Throwable {
        NetManager neta = new NetManager(globalConf());
        var listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
            /* no handler */
        }, quicTlsConfig());
        var address = (InetSocketAddress) listener.getLocalAddr();

        SslCertConfig clientSslCfg = QuicTlsTestSupport.clientConfig();
        try (QuicSimplyTlsClient tlsClient = new QuicSimplyTlsClient(address, clientSslCfg)) {
            // ── 1. Phase 1 ─────────────────────────────────────────────────────────
            tlsClient.handshakePhase1();

            byte[] scid = tlsClient.getLocalCid();
            byte[] dcid = tlsClient.getRemoteCid();
            byte[] pingPayload = QuicSimplyClient.buildPingBytes();
            DatagramSocket rawSock = tlsClient.getSocket();

            // ── 2. 注入 5 个唯一包（PN 0–4）──────────────────────────────────
            for (int i = 0; i < 5; i++) {
                byte[] pkt = buildZeroRttPacket(dcid, scid, i, pingPayload);
                rawSock.send(new DatagramPacket(pkt, pkt.length, address));
            }

            for (int i = 0; i < 3; i++) {
                byte[] pkt = buildZeroRttPacket(dcid, scid, i, pingPayload);
                rawSock.send(new DatagramPacket(pkt, pkt.length, address));
            }
            Thread.sleep(120);

            tlsClient.handshakePhase2();

            assert tlsClient.isEstablished() : "TLS connection must be established despite duplicate 0-RTT packets";

            // ── 5. 连接功能验证 ──────────────────────────────────────────────
            tlsClient.sendPing();
        }

        neta.shutdown();
    }
}
