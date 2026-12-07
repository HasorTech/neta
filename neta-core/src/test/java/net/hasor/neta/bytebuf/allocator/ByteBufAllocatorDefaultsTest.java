/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf.allocator;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufUtils;
import org.junit.jupiter.api.Test;

public class ByteBufAllocatorDefaultsTest {
    @Test
    public void defaultAllocator_notNull() {
        assert ByteBufAllocator.DEFAULT != null;
    }

    @Test
    public void defaultBuffer_hasDefaultCapacity() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.buffer();
        assert buf != null;
        assert buf.capacity() > 0 : "default buffer should have positive capacity";
        buf.free();
    }

    @Test
    public void buffer_withCapacity() {
        ByteBuf buf = ByteBufUtils.UNPOOLED_HEAP_ALLOCATOR.buffer(128);
        assert buf.capacity() == 128;
        buf.free();
    }

    @Test
    public void buffer_withZeroCapacity_returnsEmpty() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.buffer(0);
        assert buf == ByteBuf.EMPTY : "buffer(0) should return EMPTY";
    }

    @Test
    public void buffer_initCapacity_exceedsMaxCapacity_throwsIAE() {
        try {
            ByteBufAllocator.DEFAULT.buffer(100, 50);
            assert false : "should throw IllegalArgumentException";
        } catch (IllegalArgumentException e) {
            assert e.getMessage().contains("initCapacity");
        }
    }

    @Test
    public void concurrent_allocateFromDifferentAllocators() throws Exception {
        final int threadCount = 4;
        final int opsPerThread = 200;
        final java.util.concurrent.CyclicBarrier barrier = new java.util.concurrent.CyclicBarrier(threadCount);
        final java.util.concurrent.CountDownLatch latch = new java.util.concurrent.CountDownLatch(threadCount);
        final java.util.concurrent.atomic.AtomicInteger errorCount = new java.util.concurrent.atomic.AtomicInteger(0);

        ByteBufAllocator[] allocators = { ByteBufUtils.UNPOOLED_HEAP_ALLOCATOR, ByteBufUtils.UNPOOLED_DIRECT_ALLOCATOR, ByteBufUtils.POOLED_HEAP_ALLOCATOR, ByteBufUtils.POOLED_DIRECT_ALLOCATOR, };

        for (int t = 0; t < threadCount; t++) {
            final ByteBufAllocator alloc = allocators[t % allocators.length];
            new Thread(() -> {
                try {
                    barrier.await();
                    for (int i = 0; i < opsPerThread; i++) {
                        ByteBuf buf = alloc.buffer(32);
                        buf.writeBytes(new byte[] { 1, 2, 3, 4 });
                        buf.markWriter();
                        assert buf.readByte() == 1;
                        buf.free();
                    }
                } catch (Throwable e) {
                    errorCount.incrementAndGet();
                    e.printStackTrace();
                } finally {
                    latch.countDown();
                }
            }).start();
        }

        latch.await();
        assert errorCount.get() == 0 : "concurrent allocation had errors";
    }
}
