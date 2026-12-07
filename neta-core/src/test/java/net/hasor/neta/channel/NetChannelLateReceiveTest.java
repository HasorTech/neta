/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import org.junit.jupiter.api.Timeout;

public class NetChannelLateReceiveTest {
    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void removedVirtualChannelReleasesLateBatch() throws Throwable {
        verifyMissingChannel(0);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void stoppedManagerReleasesLateBatch() throws Throwable {
        verifyMissingChannel(1);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unknownChannelReleasesLateBatchDespiteCleanupFailure() throws Throwable {
        verifyMissingChannel(2);
    }

    private void verifyMissingChannel(int mode) throws Throwable {
        NetManager manager = new NetManager();
        ByteBuf input = ByteBuf.wrap(new byte[] { 1, 2, 3 });
        input.retain();
        AtomicInteger released = new AtomicInteger();
        AtomicInteger closed = new AtomicInteger();
        AtomicInteger delivered = new AtomicInteger();

        try {
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1),
                    ProtoHelper.standard().build(), VrtSoConfig.asDefault());
            channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, data -> delivered.incrementAndGet());
            SoContextService context = (SoContextService) channel.getContext();
            Object[] inputs = { input, null, (net.hasor.cobble.function.Release) () -> {
                released.incrementAndGet();
                throw new IllegalStateException("cleanup failure");
            }, (java.io.Closeable) closed::incrementAndGet };
            if (mode == 0) {
                channel.closeNow();
                channel.receiveData(inputs);
            } else if (mode == 1) {
                manager.shutdown();
                channel.receiveData(inputs);
            } else {
                context.notifyRcvChannelData(Long.MIN_VALUE, inputs);
            }

            assertEquals(1, input.refCnt(), "only the retained application reference survives");
            assertEquals(1, released.get());
            assertEquals(1, closed.get(), "cleanup continues after a failing release");
            assertEquals(0, delivered.get());
            assertArrayEquals(new byte[] { 1, 2, 3 }, input.asByteArray());
        } finally {
            try { manager.shutdown(); } finally {
                if (input.refCnt() == 2) {
                    input.release();
                }
                input.release();
            }
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closedChannelReleasesSingleInputWithoutInvokingDecoder() throws Throwable {
        verify(false, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closedChannelReleasesBatchWithoutInvokingDecoder() throws Throwable {
        verify(true, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void singleInputWaitingForChannelLockIsReleasedAfterClose() throws Throwable {
        verify(false, true);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void batchWaitingForChannelLockIsReleasedAfterClose() throws Throwable {
        verify(true, true);
    }

    private void verify(boolean batch, boolean waiting) throws Throwable {
        NetManager manager = new NetManager();
        ByteBuf input = ByteBufAllocator.DEFAULT.buffer(3);
        input.writeBytes(new byte[] { 1, 2, 3 });
        input.markWriter();
        AtomicInteger invocations = new AtomicInteger();
        AtomicReference<ProtoRcvQueue<?>> pending = new AtomicReference<>();
        Thread receiver = null;

        try {
            NetChannel channel = manager.connectSync(new VrtSocketAddress(1), ctx ->
                    ctx.addLastDecoder("partial-message", (context, src, dst) -> {
                        if (src.hasMore()) {
                            invocations.incrementAndGet();
                            pending.set(src);
                        }
                        return ProtoStatus.Stop;
                    }), VrtSoConfig.asDefault());
            input.retain();
            CompletableFuture<Void> completed = new CompletableFuture<>();
            receiver = new Thread(() -> {
                try {
                    if (batch) {
                        channel.notifyRcv(new Object[] { input });
                    } else {
                        channel.notifyRcvSingle(input);
                    }
                    completed.complete(null);
                } catch (Throwable failure) { completed.completeExceptionally(failure); }
            }, "late-channel-receive");
            synchronized (channel) {
                if (waiting) {
                    receiver.start();
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                    boolean blocked = false;

                    while (System.nanoTime() < deadline) {
                        ThreadInfo info = ManagementFactory.getThreadMXBean().getThreadInfo(receiver.getId());
                        if (info != null && info.getThreadState() == Thread.State.BLOCKED
                                && info.getLockOwnerId() == Thread.currentThread().getId()) {
                            blocked = true;
                            break;
                        }

                        Thread.yield();
                    }

                    assertTrue(blocked, "receive did not reach the held channel lock");
                }
                channel.closeNow();
                if (!waiting) {
                    receiver.start();
                }
            }
            completed.get(3, TimeUnit.SECONDS);

            assertEquals(1, input.refCnt(), "late input remained owned after close");
            assertEquals(0, invocations.get(), "closed decoder was invoked");
            assertArrayEquals(new byte[] { 1, 2, 3 }, input.asByteArray());
        } finally {
            if (receiver != null && receiver.isAlive()) {
                receiver.join(3000);
            }
            try { manager.shutdown(); } finally {
                // Preserve leak-free negative runs when the closed decoder still accepts input.
                ProtoRcvQueue<?> queue = pending.get();
                if (queue != null) {
                    queue.skipMessage(queue.queueSize());
                }
                input.release();
            }
        }
    }
}
