/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.bytebuf;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.ref.RecycleObjectPool;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import org.junit.jupiter.api.Timeout;

public class ByteBufRecycleAccountingTest {
    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void reuseDuringReleaseKeepsAllocationCountsBalanced() throws Exception {
        verifyReuse(false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void reuseDuringReleasePreservesTheNewAllocatorAccounting() throws Exception {
        verifyReuse(true);
    }

    private void verifyReuse(boolean differentAllocator) throws Exception {
        ByteBufAllocatorMetric oldMetric = new ByteBufAllocatorMetric();
        ByteBufAllocatorMetric newMetric = differentAllocator ? new ByteBufAllocatorMetric() : oldMetric;

        // A shared pool makes the released instance available to another thread immediately.
        RecycleObjectPool<RecyclingBuffer> pool = new RecycleObjectPool<>(RecyclingBuffer::new, buffer -> {}, buffer -> {}, 0, 1);
        CountDownLatch published = new CountDownLatch(1);
        CountDownLatch finishRelease = new CountDownLatch(1);
        ExecutorService worker = Executors.newSingleThreadExecutor();

        RecyclingBuffer first = pool.get();
        first.initialize(oldMetric, 32, () -> {
            pool.recycle(first);
            published.countDown();
            await(finishRelease);
        });
        RecyclingBuffer reused = null;
        try {
            Future<?> releasing = worker.submit(() -> { first.release(); });
            assertTrue(published.await(3, TimeUnit.SECONDS), "release did not publish the buffer");
            reused = pool.get();
            assertSame(first, reused, "exercise reuse of the same instance");
            reused.initialize(newMetric, 64, () -> pool.recycle(first));

            // Finish the old release after the next allocation has installed its accounting.
            finishRelease.countDown();
            releasing.get(3, TimeUnit.SECONDS);
            long activeCount = newMetric.heapActiveAllocations();
            long activeBytes = newMetric.heapActiveBytes();
            reused.release();
            reused = null;

            assertEquals(0, oldMetric.totalActiveAllocations(), "both allocations have been released");
            assertEquals(0, newMetric.totalActiveAllocations(), "the new allocator must also balance");
            assertEquals(0, oldMetric.totalActiveBytes());
            assertEquals(0, newMetric.totalActiveBytes());
            assertEquals(1, activeCount, "the new allocation was still live when the old release returned");
            assertEquals(64, activeBytes, "the old release must not clear the new capacity");
        } finally {
            finishRelease.countDown();
            worker.shutdown();
            assertTrue(worker.awaitTermination(3, TimeUnit.SECONDS), "release worker did not finish");
            if (reused != null) {
                reused.release();
            }
        }
    }

    @Test
    public void failedStorageCleanupStillFinishesAccounting() {
        ByteBufAllocatorMetric metric = new ByteBufAllocatorMetric();
        IllegalStateException failure = new IllegalStateException("storage cleanup failed");
        CompositeByteBuf buffer = new CompositeByteBuf(ByteBufAllocator.DEFAULT) {
            @Override
            protected void _free() {
                super._free();
                throw failure;
            }
        };
        buffer.initMetricTracking(metric, false, 32);

        assertSame(failure, assertThrows(IllegalStateException.class, buffer::release));
        assertEquals(0, buffer.refCnt());
        assertEquals(0, metric.totalActiveAllocations());
        assertEquals(0, metric.totalActiveBytes());
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(3, TimeUnit.SECONDS)) {
                throw new AssertionError("the next allocation did not finish");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static final class RecyclingBuffer extends CompositeByteBuf {
        private Runnable recycle;

        private RecyclingBuffer() {
            super(ByteBufAllocator.DEFAULT);
        }

        private void initialize(ByteBufAllocatorMetric metric, int capacity, Runnable recycle) {
            if (this.isFree()) {
                this.initByteBuf(ByteBufAllocator.DEFAULT, capacity);
            }
            this.initMetricTracking(metric, false, capacity);
            this.recycle = recycle;
        }

        @Override
        protected void _free() {
            Runnable recycle = this.recycle;
            super._free();
            recycle.run();
        }
    }
}
