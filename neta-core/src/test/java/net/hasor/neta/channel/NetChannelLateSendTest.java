/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufProxy;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class NetChannelLateSendTest {
    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void encodedSendArrivingAfterCloseFailsAndReleasesItsSource() throws Exception {
        NetConfig config = new NetConfig();
        config.setIoThreads(1);
        config.setTaskThreads(2);
        NetManager manager = new NetManager(config);
        ByteBuf source = ByteBuf.wrap(new byte[] { 1, 2, 3, 4 });
        source.retain();
        try (ServerSocket server = new ServerSocket()) {
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            server.setSoTimeout(3000);
            NetChannel channel = manager.connectAsync(server.getLocalSocketAddress(), ctx -> {
            }, TcpProvider.newConfig()).get(3, TimeUnit.SECONDS);
            try (Socket peer = server.accept()) {
                peer.setSoTimeout(3000);
                AtomicBoolean closedDuringConversion = new AtomicBoolean();
                ByteBuf encoded = new ByteBufProxy(source) {
                    @Override
                    public ByteBuf markWriter() {
                        super.markWriter();

                        // NetChannel already owns the encoded output but has yet to queue it.
                        channel.closeNow();
                        closedDuringConversion.set(channel.isOutputClosed());
                        return this;
                    }
                };

                Future<?> result = channel.sendData(encoded);
                assertThrows(java.util.concurrent.ExecutionException.class, () -> result.get(3, TimeUnit.SECONDS));
                channel.close().get(3, TimeUnit.SECONDS);

                assertTrue(closedDuringConversion.get());
                assertTrue(result.isDone(), "late send was left in a closed channel's queue");
                assertInstanceOf(SoCloseException.class, result.getCause());
                assertEquals(1, source.refCnt());
                assertEquals(0, channel.getPendingSendBytes());
                assertEquals(-1, peer.getInputStream().read());
            }
        } finally {
            manager.shutdown();
            if (source.refCnt() > 0) {
                source.release(source.refCnt());
            }
        }
    }
}
