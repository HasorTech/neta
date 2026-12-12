/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

public class NetChannelCloseCompletionTest {
    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    public void tcpGracefulCloseSendsFinBeforeDisposingTheConnection(boolean peerFin) throws Throwable {
        NetManager neta = new NetManager();
        try (ServerSocket listener = new ServerSocket()) {
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            listener.setSoTimeout(3000);
            NetChannel channel = neta.connectSync(listener.getLocalSocketAddress(), context -> {
            }, TcpProvider.newConfig());

            try (Socket peer = listener.accept()) {
                peer.setSoTimeout(3000);
                byte[] body = { 1, 2, 3 };
                channel.sendData(ByteBuf.wrap(body)).get(3, TimeUnit.SECONDS);
                Future<NetChannel> closed = channel.close();

                assertArrayEquals(body, peer.getInputStream().readAllBytes());
                assertThrows(TimeoutException.class, () -> closed.get(100, TimeUnit.MILLISECONDS));
                if (peerFin) {
                    peer.shutdownOutput();
                }

                assertSame(channel, closed.get(3, TimeUnit.SECONDS));
            }
        } finally {
            neta.shutdown();
        }
    }

    @Test
    public void shutdownReleasesInputOfChannelsAlreadyClosing() throws Throwable {
        long count = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
        long bytes = ByteBufAllocator.DEFAULT.metric().totalActiveBytes();
        AtomicInteger closes = new AtomicInteger();
        List<Future<NetChannel>> pending = new ArrayList<>();
        NetManager neta = new NetManager();

        try {
            for (int i = 0; i < 16; i++) {
                VrtChannel channel = open(neta, new HoldingHandler() {
                    @Override
                    public void onClose(ProtoContext context) {
                        closes.incrementAndGet();
                    }
                });
                ByteBuf input = ByteBufAllocator.DEFAULT.directBuffer(32, 32);
                input.writeByte((byte) 1);
                input.markWriter();
                channel.receiveData(input);
                pending.add(channel.close());
            }
        } finally {
            neta.shutdown();
        }

        assertEquals(16, closes.get());
        for (Future<NetChannel> future : pending) {
            assertTrue(future.isDone());
            assertNull(neta.getContext().findChannel(future.get().getChannelId()));
        }

        assertEquals(count, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
        assertEquals(bytes, ByteBufAllocator.DEFAULT.metric().totalActiveBytes());
    }

    @Test
    public void aConcurrentForceCloseDoesNotCompleteBeforeCleanup() throws Throwable {
        NetManager neta = new NetManager();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger closes = new AtomicInteger();
        AtomicReference<Throwable> failure = new AtomicReference<>();

        try {
            VrtChannel channel = open(neta, new HoldingHandler() {
                @Override
                public void onClose(ProtoContext context) {
                    closes.incrementAndGet();
                    entered.countDown();
                    try {
                        assertTrue(release.await(5, TimeUnit.SECONDS));
                    } catch (Throwable e) {
                        failure.set(e);
                    }
                }
            });
            ByteBuf input = ByteBufAllocator.DEFAULT.directBuffer(32, 32);
            input.writeByte((byte) 1);
            input.markWriter();
            channel.receiveData(input);
            Future<NetChannel> future = channel.close();
            assertTrue(entered.await(5, TimeUnit.SECONDS));

            channel.closeNow();

            assertFalse(future.isDone(), "close callback is still running");
            assertEquals(1, input.refCnt(), "queue-owned input survives an in-progress close callback");

            release.countDown();
            future.get(5, TimeUnit.SECONDS);

            assertEquals(0, input.refCnt(), "close completion includes queue cleanup");
            assertEquals(1, closes.get());
            assertNull(failure.get());
        } finally {
            release.countDown();
            neta.shutdown();
        }
    }

    @Test
    public void reentrantForceCloseDoesNotNotifyCompletionInsideOnClose() throws Throwable {
        NetManager neta = new NetManager();
        AtomicInteger closes = new AtomicInteger();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch finished = new CountDownLatch(1);

        try {
            VrtChannel channel = open(neta, new HoldingHandler() {
                @Override
                public void onClose(ProtoContext context) {
                    closes.incrementAndGet();
                    context.getChannel().closeNow();
                    try {
                        assertFalse(context.getChannel().close().isDone());
                    } catch (Throwable e) {
                        failure.set(e);
                    } finally {
                        finished.countDown();
                    }
                }
            });
            channel.close().get(5, TimeUnit.SECONDS);

            assertTrue(finished.await(5, TimeUnit.SECONDS));
            assertEquals(1, closes.get());
            assertNull(failure.get());
        } finally {
            neta.shutdown();
        }
    }

    private static VrtChannel open(NetManager neta, HoldingHandler handler) throws Throwable {
        return (VrtChannel) neta.connectSync(new VrtSocketAddress(1), ctx -> ctx.addLastDecoder("hold", handler), VrtSoConfig.asServer());
    }

    private static class HoldingHandler implements ProtoHandler<ByteBuf, ByteBuf> {
        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
            return ProtoStatus.Next;
        }
    }
}
