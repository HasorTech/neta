/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufProxy;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class SoSndWritableNotificationTest extends SoSndWatermarkTestSupport {
    @Test
    public void capacityReturnsAfterSendListenerAndBufferRelease() {
        SoSndContext queue = new SoSndContext();
        queue.setWatermarks(0, 1);
        AtomicInteger released = new AtomicInteger();
        ByteBuf buffer = new ByteBufProxy(ByteBuf.wrap(new byte[] { 7 })) {
            @Override
            public boolean release() {
                assertEquals(1, queue.pendingBytes());
                assertFalse(queue.isWritable());

                boolean result = super.release();
                released.incrementAndGet();
                return result;
            }
        };
        BasicFuture<NetChannel> sent = new BasicFuture<>();
        SoSndData data = new SoSndData(1, new Object[] { buffer }, sent, null);
        queue.offer(data);
        Future<?> ready = queue.whenWritable();
        sent.onCompleted(done -> {
            assertEquals(1, queue.pendingBytes());
            assertFalse(ready.isDone());
            assertEquals(0, released.get());
        });
        AtomicInteger callbacks = new AtomicInteger();
        ready.onCompleted(done -> {
            assertEquals(1, released.get());
            assertEquals(0, queue.pendingBytes());
            assertFalse(Thread.holdsLock(queue));
            callbacks.incrementAndGet();
        });
        assertSame(data, queue.popData());
        data.completed();

        assertEquals(1, callbacks.get());
        assertEquals(1, released.get());
    }

    @Test
    public void cancellingOneWaitDoesNotCancelOthers() throws Exception {
        verifyCancellation(false);
    }

    @Test
    public void throwingCancellationListenerStillUnregistersWaiter() throws Exception {
        verifyCancellation(true);
    }

    @Test
    public void throwingReadyListenerDoesNotStrandOtherWaiters() {
        SoSndContext queue = new SoSndContext();
        queue.setWatermarks(0, 1);
        offer(queue, 1);
        Future<?> first = queue.whenWritable();
        Future<?> second = queue.whenWritable();
        first.onCompleted(done -> {
            throw new AssertionError("listener failed");
        });
        queue.purge(null);

        assertTrue(first.isDone());
        assertTrue(second.isDone());
        assertEquals(0, queue.pendingBytes());
    }

    @Test
    public void throwingCloseListenerDoesNotStrandOtherWaiters() {
        SoSndContext queue = new SoSndContext();
        queue.setWatermarks(0, 1);
        offer(queue, 1);
        Future<?> first = queue.whenWritable();
        Future<?> second = queue.whenWritable();
        first.onFailed(done -> {
            throw new AssertionError("listener failed");
        });
        queue.closeWritableWaiters();

        assertInstanceOf(SoCloseException.class, first.getCause());
        assertInstanceOf(SoCloseException.class, second.getCause());
        queue.purge(null);
        assertEquals(0, queue.pendingBytes());
    }

    @Test
    public void reentrantClosureFailsRemainingDetachedWaiters() {
        SoSndContext queue = new SoSndContext();
        queue.setWatermarks(0, 1);
        offer(queue, 1);
        Future<?> first = queue.whenWritable();
        Future<?> second = queue.whenWritable();
        first.onCompleted(done -> queue.closeWritableWaiters());
        queue.purge(null);

        assertNull(first.getCause());
        assertInstanceOf(SoCloseException.class, second.getCause());
        assertFalse(queue.isWritable());
    }

    @Test
    public void reentrantSendingCreatesANewWaitWithoutLosingIt() {
        SoSndContext queue = new SoSndContext();
        queue.setWatermarks(0, 1);
        SoSndData first = offer(queue, 1);
        Future<?>[] next = new Future<?>[1];
        queue.whenWritable().onCompleted(done -> {
            offer(queue, 1);
            next[0] = queue.whenWritable();
            assertFalse(next[0].isDone());
        });
        assertSame(first, queue.popData());
        first.completed();

        assertNotNull(next[0]);
        assertFalse(next[0].isDone());
        queue.purge(null);
        assertTrue(next[0].isDone());
    }

    @Test
    public void throwingSendListenerStillReleasesAndWakes() {
        SoSndContext queue = new SoSndContext();
        queue.setWatermarks(0, 1);
        BasicFuture<NetChannel> sent = new BasicFuture<>();
        ByteBuf buffer = ByteBuf.wrap(new byte[1]);
        SoSndData data = new SoSndData(1, new Object[] { buffer }, sent, null);
        queue.offer(data);
        sent.onCompleted(done -> {
            throw new AssertionError("send listener failed");
        });
        Future<?> ready = queue.whenWritable();
        assertSame(data, queue.popData());
        assertThrows(AssertionError.class, data::completed);
        assertTrue(ready.isDone());
        assertTrue(buffer.isFree());
        assertEquals(0, queue.pendingBytes());
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void racingRegistrationCompletionAndCancellationNeverStrandsWaiters() throws Exception {
        ExecutorService threads = Executors.newFixedThreadPool(3);
        try {
            for (int round = 0; round < 200; round++) {
                SoSndContext queue = new SoSndContext();
                queue.setWatermarks(0, 1);
                SoSndData active = offer(queue, 1);
                assertSame(active, queue.popData());

                CountDownLatch start = new CountDownLatch(1);
                java.util.concurrent.Future<Future<?>> registering = threads.submit(() -> {
                    start.await();
                    return queue.whenWritable();
                });
                java.util.concurrent.Future<?> finishing = threads.submit(() -> {
                    start.await();
                    active.completed();
                    return null;
                });
                Future<?> cancelled = queue.whenWritable();
                java.util.concurrent.Future<?> cancelling = threads.submit(() -> {
                    start.await();
                    cancelled.cancel();
                    return null;
                });
                start.countDown();
                Future<?> registered = registering.get(3, TimeUnit.SECONDS);
                finishing.get(3, TimeUnit.SECONDS);
                cancelling.get(3, TimeUnit.SECONDS);
                registered.get(3, TimeUnit.SECONDS);

                assertTrue(cancelled.isDone());
                assertEquals(0, queue.pendingBytes());
            }
        } finally {
            threads.shutdownNow();
            assertTrue(threads.awaitTermination(3, TimeUnit.SECONDS));
        }
    }
}
