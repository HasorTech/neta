/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.internal;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.http.websocket.WebSocketMessage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class WebSocketPeerCloseQueueTest {
    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void peerCloseReleasesOnlyQueuedReferences() throws Throwable {
        verify(false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void terminationReleasesQueuedReferencesWithoutWaitingForTaskWorker() throws Throwable {
        verify(true);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void peerCloseRetiresAnUnsentApplicationCloseAndPreventsAnother() throws Throwable {
        verify(false, true);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void peerCloseDoesNotReclaimADequeuedSend() throws Throwable {
        long allocations = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
        NetManager manager = new NetManager();
        AtomicReference<DefaultWebSocketSession> session = new AtomicReference<>();
        AtomicReference<Thread> sender = new AtomicReference<>();
        java.util.concurrent.ExecutorService worker = java.util.concurrent.Executors.newSingleThreadExecutor();
        ByteBuf payload = ByteBuf.wrap(new byte[] { 1, 2, 3 });

        try {
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), ctx -> {
                session.set(new DefaultWebSocketSession(ctx, (NetChannel) ctx.getChannel(), 0, "/dequeued", null));
                ctx.addLastEncoder("owner", (context, src, dst) -> {
                    while (src.hasMore()) {
                        WebSocketMessage message = (WebSocketMessage) src.takeMessage();
                        try {
                            assertEquals(3, message.content().readableBytes());
                        } finally {
                            message.release();
                        }
                    }
                    return ProtoStatus.Next;
                });
            }, VrtSoConfig.asServer());

            java.util.concurrent.Future<?> sent;
            // Hold pipeline admission until the sender has taken the frame out of the session queue.
            synchronized (channel) {
                CountDownLatch entered = new CountDownLatch(1);
                sent = worker.submit(() -> {
                    sender.set(Thread.currentThread());
                    entered.countDown();
                    try {
                        session.get().replyPing(payload);
                    } catch (java.io.IOException failure) {
                        throw new AssertionError(failure);
                    }
                });
                assertTrue(entered.await(3, TimeUnit.SECONDS));

                java.lang.management.ThreadMXBean threads = java.lang.management.ManagementFactory.getThreadMXBean();
                java.lang.management.ThreadInfo info;
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);

                do {
                    info = threads.getThreadInfo(sender.get().getId(), 12);
                    if (info != null && info.getLockOwnerId() == Thread.currentThread().getId()) {
                        break;
                    }

                    Thread.yield();
                } while (System.nanoTime() < deadline);

                assertNotNull(info);
                assertEquals(Thread.currentThread().getId(), info.getLockOwnerId(), "sender is waiting for pipeline admission");
                assertEquals(2, payload.refCnt());

                session.get().markCloseReceived();
                session.get().markClosed();
                assertEquals(2, payload.refCnt(), "the dequeued send, not the queue, owns its retained reference");
            }

            sent.get(3, TimeUnit.SECONDS);
            assertEquals(1, payload.refCnt());
        } finally {
            worker.shutdownNow();
            assertTrue(worker.awaitTermination(3, TimeUnit.SECONDS));
            manager.shutdown();
            payload.release();
        }
        assertEquals(allocations, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
    }

    private void verify(boolean terminated) throws Throwable {
        verify(terminated, false);
    }

    private void verify(boolean terminated, boolean queueClose) throws Throwable {
        long allocations = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
        NetConfig config = new NetConfig();
        config.setTaskThreads(1);
        NetManager manager = new NetManager(config);
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        AtomicReference<DefaultWebSocketSession> session = new AtomicReference<>();
        AtomicInteger encoded = new AtomicInteger();
        ByteBuf payload = ByteBuf.wrap(new byte[] { 1, 2, 3 });

        try {
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), ctx -> {
                session.set(new DefaultWebSocketSession(ctx, (NetChannel) ctx.getChannel(), 0, "/peer-close", null));
                ctx.addLastEncoder("owner", (context, src, dst) -> {
                    while (src.hasMore()) {
                        encoded.incrementAndGet();
                        ((WebSocketMessage) src.takeMessage()).release();
                    }
                    return ProtoStatus.Next;
                });
                ctx.addLastDecoder("application", (context, src, dst) -> {
                    while (src.hasMore()) {
                        src.takeMessage();
                        if (queueClose) {
                            session.get().close(1000, "queued");
                        } else {
                            session.get().replyPing(payload);
                        }
                    }
                    return ProtoStatus.Next;
                });
            }, VrtSoConfig.asServer());

            ((SoContextService) channel.getContext()).submitSoTask(new DefaultSoTask() {
                @Override
                protected void doWork(int retry) {
                    entered.countDown();
                    try {
                        assertTrue(release.await(5, TimeUnit.SECONDS));
                    } catch (InterruptedException failure) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(failure);
                    }
                    finishTask();
                }
            }, null);
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            long beforeEnqueue = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
            channel.receiveData("enqueue");

            if (queueClose) {
                assertEquals(beforeEnqueue + 1, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
                session.get().markCloseReceived();
                session.get().close(1000, "obsolete");
                assertEquals(beforeEnqueue, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations(), "peer close must release the queued application CLOSE");
            } else {
                assertEquals(2, payload.refCnt());
                if (terminated) {
                    session.get().markClosed();
                } else {
                    session.get().markCloseReceived();
                }
                assertEquals(1, payload.refCnt(), "closing must release the queued session reference before worker recovery");
                session.get().markClosed();
                assertEquals(1, payload.refCnt());
            }

            release.countDown();
            ((SoContextService) channel.getContext()).submitSoTask(new SimpleTask(() -> {
            }), null).get(3, TimeUnit.SECONDS);
            assertEquals(0, encoded.get(), "closing frames were sent after the peer or transport closed");
        } finally {
            release.countDown();
            manager.shutdown();
            payload.release();
        }
        assertEquals(allocations, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
    }
}
