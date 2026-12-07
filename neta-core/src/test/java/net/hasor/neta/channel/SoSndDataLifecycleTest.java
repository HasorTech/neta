/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.nio.ByteBuffer;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufProxy;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import org.junit.jupiter.api.Timeout;

public class SoSndDataLifecycleTest {
    @Test
    public void completionAndFailureReleaseOnlyOnce() {
        for (boolean successFirst : new boolean[] { true, false }) {
            try (ObservedBuffer source = new ObservedBuffer()) {
                BasicFuture<NetChannel> result = new BasicFuture<>();
                SoSndData data = new SoSndData(4, new Object[] { source }, result, null);
                RuntimeException failure = new RuntimeException("closed");
                if (successFirst) {
                    data.completed();
                    data.failed(failure);
                    data.completed();
                    assertNull(result.getCause());
                } else {
                    data.failed(failure);
                    data.completed();
                    data.failed(new RuntimeException("late failure"));
                    assertSame(failure, result.getCause());
                }

                assertEquals(1, source.releases.get());
                assertEquals(1, source.refCnt());
                assertFalse(data.hasReadable());
            }
        }
    }

    @Test
    public void reentrantCompletionDoesNotReleaseTwice() {
        try (ObservedBuffer source = new ObservedBuffer()) {
            BasicFuture<NetChannel> result = new BasicFuture<>();
            SoSndData data = new SoSndData(4, new Object[] { source }, result, null);
            result.onCompleted(done -> data.failed(new RuntimeException("closed from callback")));
            data.completed();

            assertEquals(1, source.releases.get());
            assertEquals(1, source.refCnt());
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void purgeRacingCompletionReleasesOnlyOnce() throws Exception {
        ExecutorService threads = Executors.newFixedThreadPool(2);
        try {
            for (int round = 0; round < 100; round++) {
                try (ObservedBuffer source = new ObservedBuffer()) {
                    SoSndContext queue = new SoSndContext();
                    SoSndData data = new SoSndData(4, new Object[] { source }, new BasicFuture<>(), null);
                    queue.offer(data);
                    CountDownLatch start = new CountDownLatch(1);
                    java.util.concurrent.Future<?> completed = threads.submit(() -> {
                        await(start);
                        data.completed();
                    });
                    java.util.concurrent.Future<?> purged = threads.submit(() -> {
                        await(start);
                        queue.purge(new RuntimeException("forced close"));
                    });
                    start.countDown();
                    completed.get(3, TimeUnit.SECONDS);
                    purged.get(3, TimeUnit.SECONDS);

                    assertEquals(1, source.releases.get(), "round " + round);
                    assertTrue(queue.isEmpty());
                }
            }
        } finally {
            threads.shutdownNow();
            assertTrue(threads.awaitTermination(3, TimeUnit.SECONDS));
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void failureWaitsForInFlightCopy() throws Exception {
        assertFailureWaitsForTransfer(false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void failureWaitsForInFlightPull() throws Exception {
        assertFailureWaitsForTransfer(true);
    }

    private void assertFailureWaitsForTransfer(boolean pull) throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        ExecutorService thread = Executors.newSingleThreadExecutor();

        try (ObservedBuffer source = new ObservedBuffer() {
            @Override
            public int readBuffer(ByteBuffer dst) {
                entered.countDown();
                await(resume);
                return super.readBuffer(dst);
            }

            @Override
            public byte[] asByteArray() {
                entered.countDown();
                await(resume);
                return super.asByteArray();
            }
        }) {
            BasicFuture<NetChannel> result = new BasicFuture<>();
            SoSndData data = new SoSndData(4, new Object[] { source }, result, null);
            SoSndContext queue = new SoSndContext();
            queue.setWatermarks(0, 4);
            queue.offer(data);
            var writable = queue.whenWritable();
            java.util.concurrent.Future<?> copying = thread.submit(() -> {
                if (pull) {
                    assertArrayEquals(new byte[] { 1, 2, 3, 4 }, data.transferPull());
                } else {
                    ByteBuffer target = ByteBuffer.allocate(4);
                    assertEquals(4, data.transferTo(target));
                    assertArrayEquals(new byte[] { 1, 2, 3, 4 }, target.array());
                }
            });

            try {
                assertTrue(entered.await(3, TimeUnit.SECONDS));

                RuntimeException failure = new RuntimeException("closed during transfer");
                queue.purge(failure);

                assertTrue(queue.isEmpty());
                assertFalse(result.isDone(), "future completed while the source was still in use");
                assertFalse(writable.isDone());
                assertEquals(4, queue.pendingBytes());
                assertEquals(0, source.releases.get());

                resume.countDown();
                copying.get(3, TimeUnit.SECONDS);

                assertSame(failure, result.getCause());
                assertEquals(1, source.releases.get());
                assertEquals(1, source.refCnt());
                assertTrue(writable.isDone());
                assertEquals(0, queue.pendingBytes());
            } finally {
                resume.countDown();
                copying.get(3, TimeUnit.SECONDS);
            }
        } finally {
            resume.countDown();
            thread.shutdownNow();
            assertTrue(thread.awaitTermination(3, TimeUnit.SECONDS));
        }
    }

    @Test
    public void reentrantFailureDefersReleaseUntilCopyReturns() {
        BasicFuture<NetChannel> result = new BasicFuture<>();
        SoSndData[] data = new SoSndData[1];
        RuntimeException failure = new RuntimeException("closed inside transfer");

        try (ObservedBuffer source = new ObservedBuffer() {
            @Override
            public int readBuffer(ByteBuffer dst) {
                data[0].failed(failure);
                assertFalse(result.isDone());
                assertEquals(0, releases.get());
                return super.readBuffer(dst);
            }
        }) {
            data[0] = new SoSndData(4, new Object[] { source }, result, null);
            assertEquals(4, data[0].transferTo(ByteBuffer.allocate(4)));
            assertSame(failure, result.getCause());
            assertEquals(1, source.releases.get());
        }
    }

    @Test
    public void terminalDataCannotBeTransferredAgain() {
        try (ObservedBuffer source = new ObservedBuffer()) {
            SoSndData data = new SoSndData(4, new Object[] { source }, new BasicFuture<>(), null);
            data.failed(new RuntimeException("closed"));

            assertFalse(data.hasReadable());
            assertEquals(0, data.transferTo(ByteBuffer.allocate(4)));
            assertNull(data.transferPull());
            assertNull(data.transferTake());
            assertEquals(0, source.readerIndex());
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(3, TimeUnit.SECONDS)) {
                throw new AssertionError("transfer gate timed out");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static class ObservedBuffer extends ByteBufProxy implements AutoCloseable {
        final AtomicInteger releases = new AtomicInteger();

        private ObservedBuffer() {
            super(ByteBuf.wrap(new byte[] { 1, 2, 3, 4 }));
            // Keep a test-owned reference so an incorrect early release cannot access freed memory.
            retain();
        }

        @Override
        public boolean release() {
            this.releases.incrementAndGet();
            return super.release();
        }

        @Override
        public void close() {
            if (refCnt() > 0) {
                super.release(refCnt());
            }
        }
    }
}
