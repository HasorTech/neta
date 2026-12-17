/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.udp;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.ThreadUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import org.junit.jupiter.api.Test;
import static net.hasor.neta.channel.AbstractSoTest.*;

/**
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2022-11-01
 */
public class UdpJvm2NetaTest {
    @Test
    public void jvm2Neta() throws Throwable {
        int safePort = safePort();
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", safePort);
        NetManager neta = new NetManager(globalConf());

        AtomicBoolean udpRead = new AtomicBoolean(false);
        java.util.concurrent.atomic.AtomicReference<ByteBuf> observed = new java.util.concurrent.atomic.AtomicReference<>();

        ProtoInitializer initializer = ctx -> ctx.<ByteBuf, String>nextDecoder((context, src, dst) -> {
            while (src.hasMore()) {
                ByteBuf data = src.takeMessage();
                observed.set(data.retain());
                try {
                    int len = data.readableBytes();
                    byte[] bytes = new byte[len];
                    data.readBytes(bytes);
                    udpRead.set(StringUtils.equals(new String(bytes), "Hello UDP"));
                } finally {
                    data.release();
                }
            }
            return ProtoStatus.Next;
        });

        UdpSoConfig udpConf = udpConfig(128, 4096);
        udpConf.setSoReadTimeoutMs(-1);
        neta.bind(address, initializer, udpConf);

        //
        DatagramSocket socket = new DatagramSocket();
        byte[] sendData = "Hello UDP".getBytes(StandardCharsets.UTF_8);
        DatagramPacket sendPacket = new DatagramPacket(sendData, sendData.length, address);
        socket.send(sendPacket);
        socket.close();

        int i = 100 * 50; // max 5sce
        while (!udpRead.get()) {
            ThreadUtils.sleep(100);
            i--;
            if (i <= 0) {
                break;
            }
        }

        try {
            assert udpRead.get();
            neta.shutdown();
            org.junit.jupiter.api.Assertions.assertEquals(1, observed.get().refCnt(), "only the observer may retain received content");
        } finally {
            neta.shutdown();
            if (observed.get() != null) {
                observed.get().release();
            }
        }
    }
}
