/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.net.InetSocketAddress;
import java.nio.channels.DatagramChannel;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.channel.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

class QuicExecutorClosedCleanupTest {
    @Test
    @Timeout(20)
    void closingAfterExecutorShutdownReleasesParentAndChildren() throws Throwable {
        checkCleanup(1);
    }

    @Test
    @Timeout(20)
    void closingWithExecutorRunningReleasesParentAndChildren() throws Throwable {
        checkCleanup(0);
    }

    @Test
    @Timeout(20)
    void closingExecutorDuringParentCloseStillReleasesChildren() throws Throwable {
        checkCleanup(2);
    }

    private void checkCleanup(int shutdownTiming) throws Throwable {
        SoContextService context = WriteRetryTestHelper.createContextService();
        ProtoInitializer initializer = build -> build.addLastDecoder("hold", (ProtoHandler<ByteBuf, ByteBuf>) (ctx, source, destination) -> ProtoStatus.Next);
        QuicChannelAsync transport = null;
        QuicChannel parent = null;
        QuicStreamChannel first = null;
        QuicStreamChannel second = null;
        try (DatagramChannel local = DatagramChannel.open(); DatagramChannel peer = DatagramChannel.open()) {
            local.bind(new InetSocketAddress("127.0.0.1", 0));
            peer.bind(new InetSocketAddress("127.0.0.1", 0));
            QuicSoConfig config = new QuicSoConfig();
            QuicAsyncChannelHandshake handshake = new QuicAsyncChannelHandshake(true, config, local, peer.getLocalAddress(), false);
            handshake.initTlsEngine();
            handshake.initiateClientHandshake(peer.getLocalAddress());
            QuicPacket.ParsedPacket response = new QuicPacket.ParsedPacket();
            response.scid = new byte[8];
            response.payload = new byte[0];
            handshake.processClientInitialResponse(response);
            transport = new QuicChannelAsync(handshake.buildInitConfigData(local.getLocalAddress(), peer.getLocalAddress()), local, config, context, initializer, null, handshake);
            parent = new QuicChannel(transport);
            context.initChannel(parent, true);
            first = transport.newStreamChannel(0).get(3, TimeUnit.SECONDS);
            second = transport.newStreamChannel(4).get(3, TimeUnit.SECONDS);

            CountDownLatch closed = new CountDownLatch(3);
            var closeOrder = new ConcurrentLinkedQueue<Long>();
            parent.onClose(channel -> {
                closeOrder.add(channel.getChannelId());
                if (shutdownTiming == 2) {
                    context.shutdown();
                }
                closed.countDown();
            });
            for (var child : new QuicStreamChannel[] { first, second }) {
                child.onClose(channel -> {
                    closeOrder.add(channel.getChannelId());
                    closed.countDown();
                });
            }
            ByteBuf parentInput = hold(context, parent);
            ByteBuf firstInput = hold(context, first);
            ByteBuf secondInput = hold(context, second);
            assertSame(parent, context.findChannel(parent.getChannelId()));
            assertSame(first, context.findChannel(first.getChannelId()));
            assertSame(second, context.findChannel(second.getChannelId()));

            if (shutdownTiming == 1) {
                context.shutdown();
            }
            transport.close();
            boolean allClosed = closed.await(3, TimeUnit.SECONDS);
            assertTrue(allClosed, "parent/first/second closed=" + parent.isClose() + "/" + first.isClose() + "/" + second.isClose() + ", input refCnt=" + parentInput.refCnt() + "/" + firstInput.refCnt() + "/" + secondInput.refCnt());
            assertEquals(parent.getChannelId(), closeOrder.remove(), "Close the parent before scheduling its children");
            assertEquals(2, closeOrder.size());
            assertTrue(parent.isClose());
            assertTrue(first.isClose());
            assertTrue(second.isClose());
            assertNull(context.findChannel(parent.getChannelId()), "closed connection remains registered");
            assertNull(context.findChannel(first.getChannelId()), "first closed stream remains registered");
            assertNull(context.findChannel(second.getChannelId()), "second closed stream remains registered");
            assertEquals(0, parentInput.refCnt(), "parent's queued input must be released");
            assertEquals(0, firstInput.refCnt(), "first stream's queued input must be released");
            assertEquals(0, secondInput.refCnt(), "second stream's queued input must be released");
        } finally {
            if (parent != null) {
                parent.closeNow();
            }
            if (first != null) {
                first.closeNow();
            }
            if (second != null) {
                second.closeNow();
            }
            if (transport != null) {
                transport.close();
            }
            context.shutdown();
        }
    }

    private static ByteBuf hold(SoContextService context, NetChannel channel) {
        ByteBuf input = ByteBufUtils.DEFAULT_ALLOCATOR.buffer(1);
        input.writeBytes(new byte[] { 42 });
        input.markWriter();
        context.notifyRcvChannelData(channel.getChannelId(), input);
        assertEquals(1, input.refCnt(), "pipeline must retain the input until channel close");
        return input;
    }
}
