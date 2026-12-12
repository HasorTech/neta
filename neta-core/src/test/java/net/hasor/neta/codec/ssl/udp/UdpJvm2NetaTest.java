/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.ssl.udp;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.util.ArrayList;
import java.util.List;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLSession;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.ThreadUtils;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.codec.MyRcvToListProtoHandler;
import net.hasor.neta.codec.ssl.AbstractSslTest;
import net.hasor.neta.codec.ssl.SoSslUtils;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslProtocol;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static net.hasor.neta.codec.AbstractSoTest.*;

/**
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2022-11-01
 */
public class UdpJvm2NetaTest extends AbstractSslTest {

    private static void sslHandshake(SSLEngine sslEngine, DatagramChannel udpClient, InetSocketAddress address) throws IOException {
        SSLSession sslSession = sslEngine.getSession();
        ByteBuffer sslOutAppBuffer = ByteBuffer.allocate(sslSession.getApplicationBufferSize());
        ByteBuffer sslOutNetBuffer = ByteBuffer.allocate(sslSession.getPacketBufferSize());
        ByteBuffer sslInAppBuffer = ByteBuffer.allocate(sslSession.getApplicationBufferSize());
        ByteBuffer sslInNetBuffer = ByteBuffer.allocate(sslSession.getPacketBufferSize());
        sslInNetBuffer.limit(0);

        sslEngine.beginHandshake();
        while (true) {
            SSLEngineResult.HandshakeStatus result = sslEngine.getHandshakeStatus();
            if (result == SSLEngineResult.HandshakeStatus.NEED_UNWRAP) {
                // A single UDP datagram can contain multiple DTLS records.
                if (!sslInNetBuffer.hasRemaining()) {
                    sslInNetBuffer.clear();
                    udpClient.read(sslInNetBuffer);
                    sslInNetBuffer.flip();
                }
                result = sslEngine.unwrap(sslInNetBuffer, sslInAppBuffer).getHandshakeStatus();
            } else if (result == SSLEngineResult.HandshakeStatus.NEED_UNWRAP_AGAIN) {
                result = sslEngine.unwrap(sslInNetBuffer, sslInAppBuffer).getHandshakeStatus();
            } else if (result == SSLEngineResult.HandshakeStatus.NEED_WRAP) {
                sslOutNetBuffer.clear();
                SSLEngineResult wrap = sslEngine.wrap(sslOutAppBuffer, sslOutNetBuffer);
                if (wrap.getStatus() == SSLEngineResult.Status.BUFFER_OVERFLOW) {
                    sslOutNetBuffer = ByteBuffer.allocate(sslEngine.getSession().getPacketBufferSize());
                    continue;
                }

                result = wrap.getHandshakeStatus();
                sslOutNetBuffer.flip();
                udpClient.send(sslOutNetBuffer, address);
            } else if (result == SSLEngineResult.HandshakeStatus.NEED_TASK) {
                sslEngine.getDelegatedTask().run();
                result = sslEngine.getHandshakeStatus();
            }

            if (result == SSLEngineResult.HandshakeStatus.FINISHED) {
                return;
            }
        }
    }

    @Test
    @Timeout(15)
    public void jvm_2_neta() throws Exception {
        int safePort = safePort();
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", safePort);
        SslConfig sslConf = SoSslUtils.sslConfig(SslProtocol.DTLS_v1_2);

        // server
        List<String> rcvMessage = new ArrayList<>();
        ProtoInitializer serverProto = SoSslUtils.udpSslSocketProtoStack(sslConf, new MyRcvToListProtoHandler(rcvMessage));
        try (NetManager neta = new NetManager(globalConf()); DatagramChannel udpClient = DatagramChannel.open()) {
            neta.bind(address, serverProto, udpConfig(4096, 4096));
            udpClient.connect(address);

            SSLContext sslContext = SoSslUtils.sslContext(SslProtocol.DTLS_v1_2);
            SSLEngine sslEngine = sslContext.createSSLEngine("127.0.0.1", safePort);
            sslEngine.setUseClientMode(true);
            sslHandshake(sslEngine, udpClient, address);

            SSLSession sslSession = sslEngine.getSession();
            ByteBuffer sslOutAppBuffer = ByteBuffer.allocate(sslSession.getApplicationBufferSize());
            ByteBuffer sslOutNetBuffer = ByteBuffer.allocate(sslSession.getPacketBufferSize());
            sslOutAppBuffer.put("Hello Server, this message form client.\n".getBytes());
            sslOutAppBuffer.flip();
            sslEngine.wrap(sslOutAppBuffer, sslOutNetBuffer).getHandshakeStatus();
            sslOutNetBuffer.flip();
            udpClient.send(sslOutNetBuffer, address);

            ThreadUtils.sleep(500);
            assert StringUtils.equals(rcvMessage.get(0), "Hello Server, this message form client.");
        }
    }
}
