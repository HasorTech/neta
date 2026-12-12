/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.net.InetSocketAddress;
import java.nio.channels.DatagramChannel;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicDataFrames;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

class QuicDeliverySchedulingTest {
    @Test
    @Timeout(15)
    void occupiedDeliveryDoesNotResubmitUntilOwnerReleases() throws Throwable {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch bothDelivered = new CountDownLatch(2);
        List<Integer> received = Collections.synchronizedList(new ArrayList<>());
        ProtoInitializer initializer = context -> {
            if (context.getChannel() instanceof QuicStreamChannel) {
                context.addLast(new QuicMessageByteBufDuplex());
                context.addLastDecoder("hold-first", new ProtoHandler<ByteBuf, ByteBuf>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext ctx, ProtoRcvQueue<ByteBuf> source, ProtoSndQueue<ByteBuf> destination) {
                        while (source.hasMore()) {
                            ByteBuf data = source.takeMessage();
                            try {
                                if (data.readableBytes() == 0) {
                                    continue;
                                }
                                int value = Byte.toUnsignedInt(data.asByteArray()[0]);
                                received.add(value);
                                bothDelivered.countDown();
                                if (value == 1) {
                                    entered.countDown();
                                    try {
                                        if (!release.await(5, TimeUnit.SECONDS)) {
                                            throw new IllegalStateException("First delivery was not released");
                                        }
                                    } catch (InterruptedException interrupted) {
                                        Thread.currentThread().interrupt();
                                        throw new IllegalStateException(interrupted);
                                    }
                                }
                            } finally {
                                data.release();
                            }
                        }
                        return ProtoStatus.Next;
                    }
                });
            }
        };
        var deliverySubmissions = new AtomicInteger();
        var context = new SoTaskCaptureContext(task -> {
            if (task instanceof SimpleTask) {
                deliverySubmissions.incrementAndGet();
            }
        });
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
            QuicChannelAsync transport = new QuicChannelAsync(handshake.buildInitConfigData(local.getLocalAddress(), peer.getLocalAddress()), local, config, context, initializer, null, handshake);
            try {
                QuicChannel channel = new QuicChannel(transport);
                assertNotNull(channel.newBidiStreamAsync().get(3, TimeUnit.SECONDS));

                assertBarrier(context);
                byte[] firstFrame = QuicDataFrames.encodeStream(0, 0, new byte[] { 1 }, 0, 1, false);
                byte[] secondFrame = QuicDataFrames.encodeStream(0, 1, new byte[] { 2 }, 0, 1, false);
                CompletableFuture<Void> first = CompletableFuture.runAsync(() -> transport.dispatchReceivedFrames(100, firstFrame));
                try {
                    assertTrue(entered.await(3, TimeUnit.SECONDS), "First delivery did not enter the application pipeline");
                    CompletableFuture<Void> second = CompletableFuture.runAsync(() -> transport.dispatchReceivedFrames(101, secondFrame));
                    second.get(3, TimeUnit.SECONDS);

                    assertBarrier(context);
                    int before = deliverySubmissions.get();
                    transport.resumePendingReads();

                    CompletableFuture<Integer> observed = new CompletableFuture<>();
                    submitBarrier(context, () -> observed.complete(deliverySubmissions.get()));
                    int submissions = observed.get(3, TimeUnit.SECONDS) - before;
                    assertEquals(1, submissions, "Expected exactly one retry before the FIFO barrier");
                } finally {
                    release.countDown();
                }
                first.get(3, TimeUnit.SECONDS);
                assertTrue(bothDelivered.await(3, TimeUnit.SECONDS), "Deferred input did not resume");
                assertEquals(List.of(1, 2), received);
                assertFalse(transport.isClosed());
            } finally {
                transport.close();
            }
        } finally {
            context.shutdown();
        }
    }

    private static void assertBarrier(SoContextService context) throws Exception {
        CompletableFuture<Void> barrier = new CompletableFuture<>();
        submitBarrier(context, () -> barrier.complete(null));
        barrier.get(3, TimeUnit.SECONDS);
    }

    private static void submitBarrier(SoContextService context, Runnable run) {
        context.submitSoTask(new DefaultSoTask() {
            @Override
            protected void doWork(int retryCount) {
                run.run();
                finishTask();
            }
        }, null);
    }
}
