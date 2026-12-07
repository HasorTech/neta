/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.tcp;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetConfig;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.SoConfig;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import org.junit.jupiter.api.Timeout;

public class TcpPartialWriteTest {
    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void sendFutureWaitsForAllSwapBytesBeforeClose() throws Exception {
        NetConfig netConfig = new NetConfig();
        netConfig.setIoThreads(1);
        netConfig.setTaskThreads(2);
        NetManager manager = new NetManager(netConfig);
        try (ServerSocket server = new ServerSocket()) {
            server.setReceiveBufferSize(1024);
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            server.setSoTimeout(3000);
            TcpSoConfig config = SoConfig.TCP();
            config.setSoSndBuf(1024);
            config.setSwapSndBuf(65536);
            config.setSoWriteTimeoutMs(-1);
            NetChannel channel = manager.connectAsync(server.getLocalSocketAddress(), ctx -> { }, config).get(3, TimeUnit.SECONDS);
            try (Socket peer = server.accept()) {
                peer.setSoTimeout(5000);
                byte[] payload = new byte[65536];
                for (int index = 0; index < payload.length; index++) {
                    payload[index] = (byte) (index * 31 + index / 257);
                }
                Future<?> sent = channel.sendData(ByteBuf.wrap(payload));
                try {
                    sent.get(200, TimeUnit.MILLISECONDS);
                    fail("send completed while the small receive window was still blocked");
                } catch (TimeoutException expected) {
                    assertFalse(sent.isDone());
                }
                AtomicLong completedBytes = new AtomicLong(-1);
                sent.onCompleted(done -> {
                    completedBytes.set(channel.getSndBytes());
                    channel.close();
                });

                assertArrayEquals(payload, peer.getInputStream().readNBytes(payload.length));
                assertEquals(-1, peer.getInputStream().read());
                sent.get(3, TimeUnit.SECONDS);
                assertEquals(payload.length, completedBytes.get());
            }
        } finally {
            manager.shutdown();
        }
    }
}
