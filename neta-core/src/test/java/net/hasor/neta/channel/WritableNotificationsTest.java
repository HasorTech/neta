/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.lang.ref.WeakReference;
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

public class WritableNotificationsTest {
    @Test
    public void encodedBytePressureResumesOnlyAtLowWatermark() {
        SoSndContext queue = new SoSndContext();
        AtomicInteger resumed = new AtomicInteger();
        queue.setWatermarks(2, 4, resumed::incrementAndGet);
        queue.dataQueued(2);
        queue.dataQueued(1);
        assertFalse(queue.isBackpressured());
        queue.dataQueued(1);
        assertTrue(queue.isBackpressured());
        queue.dataCompleted(1);
        assertTrue(queue.isBackpressured());
        assertEquals(0, resumed.get());
        queue.dataCompleted(1);
        assertFalse(queue.isBackpressured());
        queue.dataCompleted(2);
        assertEquals(1, resumed.get());
    }

    @Test
    public void byteAccountingIncludesListenerAndBufferRelease() {
        SoSndContext queue = new SoSndContext();
        AtomicInteger released = new AtomicInteger();
        ByteBuf buffer = new ByteBufProxy(ByteBuf.wrap(new byte[] { 7 })) {
            @Override
            public boolean release() {
                assertEquals(1, queue.pendingBytes());

                boolean result = super.release();
                released.incrementAndGet();
                return result;
            }
        };
        BasicFuture<NetChannel> sent = new BasicFuture<>();
        SoSndData data = new SoSndData(1, new Object[] { buffer }, sent, null);
        queue.offer(data);
        sent.onCompleted(done -> {
            assertEquals(1, queue.pendingBytes());
            assertEquals(0, released.get());
        });
        assertSame(data, queue.popData());
        data.completed();

        assertEquals(1, released.get());
        assertEquals(0, queue.pendingBytes());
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
        SendInput input = new SendInput(1);
        WritableNotifications queue = new WritableNotifications(null, input::hasSlot);
        assertTrue(input.offerMessage(1));
        Future<?> first = queue.whenWritable();
        Future<?> second = queue.whenWritable();
        first.onCompleted(done -> {
            throw new AssertionError("listener failed");
        });
        drain(queue, input);

        assertTrue(first.isDone());
        assertTrue(second.isDone());
        assertEquals(0, input.queueSize());
    }

    @Test
    public void throwingCloseListenerDoesNotStrandOtherWaiters() {
        SendInput input = new SendInput(1);
        WritableNotifications queue = new WritableNotifications(null, input::hasSlot);
        assertTrue(input.offerMessage(1));
        Future<?> first = queue.whenWritable();
        Future<?> second = queue.whenWritable();
        first.onFailed(done -> {
            throw new AssertionError("listener failed");
        });
        queue.closeWritableWaiters();

        assertInstanceOf(SoCloseException.class, first.getCause());
        assertInstanceOf(SoCloseException.class, second.getCause());
        drain(queue, input);
        assertEquals(0, input.queueSize());
    }

    @Test
    public void reentrantClosureFailsRemainingDetachedWaiters() {
        SendInput input = new SendInput(1);
        WritableNotifications queue = new WritableNotifications(null, input::hasSlot);
        assertTrue(input.offerMessage(1));
        Future<?> first = queue.whenWritable();
        Future<?> second = queue.whenWritable();
        first.onCompleted(done -> queue.closeWritableWaiters());
        drain(queue, input);

        assertNull(first.getCause());
        assertInstanceOf(SoCloseException.class, second.getCause());
        assertFalse(queue.isWritable());
    }

    @Test
    public void reentrantSendingCreatesANewWaitWithoutLosingIt() {
        SendInput input = new SendInput(1);
        WritableNotifications queue = new WritableNotifications(null, input::hasSlot);
        assertTrue(input.offerMessage(1));
        Future<?>[] next = new Future<?>[1];
        queue.whenWritable().onCompleted(done -> {
            assertTrue(input.offerMessage(1));
            next[0] = queue.whenWritable();
            assertFalse(next[0].isDone());
        });
        drain(queue, input);

        assertNotNull(next[0]);
        assertFalse(next[0].isDone());
        drain(queue, input);
        assertTrue(next[0].isDone());
    }

    @Test
    public void throwingSendListenerStillReleases() {
        SoSndContext queue = new SoSndContext();
        BasicFuture<NetChannel> sent = new BasicFuture<>();
        ByteBuf buffer = ByteBuf.wrap(new byte[1]);
        SoSndData data = new SoSndData(1, new Object[] { buffer }, sent, null);
        queue.offer(data);
        sent.onCompleted(done -> {
            throw new AssertionError("send listener failed");
        });
        assertSame(data, queue.popData());
        assertThrows(AssertionError.class, data::completed);
        assertTrue(buffer.isFree());
        assertEquals(0, queue.pendingBytes());
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void racingRegistrationCompletionAndCancellationNeverStrandsWaiters() throws Exception {
        ExecutorService threads = Executors.newFixedThreadPool(3);
        try {
            for (int round = 0; round < 200; round++) {
                SendInput input = new SendInput(1);
                WritableNotifications queue = new WritableNotifications(null, input::hasSlot);
                assertTrue(input.offerMessage(1));

                CountDownLatch start = new CountDownLatch(1);
                java.util.concurrent.Future<Future<?>> registering = threads.submit(() -> {
                    start.await();
                    return queue.whenWritable();
                });
                java.util.concurrent.Future<?> finishing = threads.submit(() -> {
                    start.await();
                    drain(queue, input);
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
                assertEquals(0, input.queueSize());
            }
        } finally {
            threads.shutdownNow();
            assertTrue(threads.awaitTermination(3, TimeUnit.SECONDS));
        }
    }

    private static void drain(WritableNotifications queue, SendInput input) {
        input.takeMessage();
        queue.signalSendCapacity();
    }

    void verifyCancellation(boolean throwsError) throws Exception {
        SendInput input = new SendInput(1);
        WritableNotifications queue = new WritableNotifications(null, input::hasSlot);
        try {
            assertTrue(input.offerMessage(1));
            Future<?> survivor = queue.whenWritable();
            WeakReference<Future<?>> cancelled = cancelWaiter(queue, throwsError);
            for (int attempt = 0; attempt < 20 && !cancelled.refersTo(null); attempt++) {
                System.gc();
                if (!cancelled.refersTo(null)) {
                    Thread.sleep(100);
                }
            }

            assertTrue(cancelled.refersTo(null), "the blocked queue still retains its cancelled waiter");
            assertFalse(survivor.isDone());
            drain(queue, input);

            assertTrue(survivor.isDone());
            assertNull(survivor.getCause());
        } finally {
            drain(queue, input);
        }
    }

    static WeakReference<Future<?>> cancelWaiter(WritableNotifications queue, boolean throwsError) {
        Future<?> cancelled = queue.whenWritable();
        if (throwsError) {
            cancelled.onCancel(done -> {
                throw new AssertionError("listener failed");
            });
            assertThrows(AssertionError.class, cancelled::cancel);
        } else {
            assertTrue(cancelled.cancel());
        }

        assertTrue(cancelled.isCancelled());
        return new WeakReference<>(cancelled);
    }
}
