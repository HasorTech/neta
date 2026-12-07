/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.bytebuf;
import java.nio.ByteBuffer;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class BufferPoolLifetimeTest {
    @Test
    public void releasedStorageIsReusableAfterItsThreadExits() throws Exception {
        BufferPool pool = new BufferPool(1, 1, 3);
        for (int i = 0; i < 16; i++) {
            AtomicReference<Throwable> failure = new AtomicReference<>();
            Thread worker = new Thread(() -> {
                try {
                    Buffer storage = pool.requestBuffer(8, ByteBuffer::allocate);
                    PooledByteBuf buffer = PooledByteBuf.RECYCLER.get();
                    buffer.initBuffer(ByteBufUtils.POOLED_HEAP_ALLOCATOR, 8, 8, storage, pool);
                    try {
                        buffer.writeByte((byte) 42);
                        buffer.markWriter();
                        assertEquals(42, buffer.getByte(0));
                    } finally {
                        buffer.release();
                    }
                } catch (Throwable e) {
                    failure.set(e);
                }
            }, "pool-cache-owner");

            worker.start();
            worker.join(5000);

            assertFalse(worker.isAlive(), "allocation worker did not terminate");
            assertNull(failure.get(), "iteration " + i + ": " + failure.get());
        }

        assertEquals(8, pool.getMemCapacity());
    }

    @Test
    public void livePagesCannotBeReclaimedWithTheirChunk() {
        BufferPool pool = new BufferPool(1, -1, 5);
        PageChunkPool chunk = ByteBufTestResources.addHeapChunk(pool);
        PageChunkSplit pages = chunk.requestPages(1);
        assertNotNull(pages);
        try {
            pool.freeAllocator(chunk);
            assertEquals(32, pool.getMemCapacity(), "a live page must keep its backing storage");
            assertTrue(pool.getMemory(chunk.getMemAddress()).isAvailable());
        } finally {
            pages.free();
        }
    }

    @Test
    public void reclaimedChunkCannotAllocateNewPages() {
        BufferPool pool = new BufferPool(1, -1, 5);
        PageChunkPool chunk = ByteBufTestResources.addHeapChunk(pool);
        pool.freeAllocator(chunk);
        assertEquals(0, pool.getMemCapacity());
        PageChunkSplit pages = chunk.requestPages(1);
        try {
            assertNull(pages, "a detached chunk must reject allocation");
        } finally {
            if (pages != null) {
                pages.free();
            }
        }
    }

    @Test
    public void byteCapacityRatherThanPageCountSelectsPooledStorage() {
        BufferPool pool = new BufferPool(4096, 1, 2);
        Buffer buffer = pool.requestBuffer(8192, ByteBuffer::allocate);

        try {
            assertTrue(buffer instanceof BufferTarget, "8192 bytes fit in four 4096-byte pages");
            assertEquals(8192, buffer.capacity());
            assertEquals(16384, pool.getMemCapacity());
        } finally {
            buffer.free();
        }
    }

    @Test
    public void onlyOneReleasedAllocationCanPinPagesInEachPool() {
        BufferPool pool = new BufferPool(1, 1, 3);
        PageChunkPool chunk = ByteBufTestResources.addHeapChunk(pool);
        PooledByteBuf first = pooled(pool, 4);
        PooledByteBuf second = pooled(pool, 4);
        first.release();
        second.release();
        assertEquals(50.0, chunk.getUsage(), 0.0);
    }

    @Test
    public void largeReleasedAllocationDoesNotRemainReserved() {
        BufferPool pool = new BufferPool(1, 1, 17);
        PageChunkPool chunk = ByteBufTestResources.addHeapChunk(pool);
        PooledByteBuf buffer = pooled(pool, 65536);
        buffer.release();
        assertEquals(0.0, chunk.getUsage(), 0.0);
    }

    @Test
    public void allocationAndRetirementHaveOnlyOneWinner() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            for (int i = 0; i < 256; i++) {
                PageChunkPool chunk = new PageChunkPool(i, 1, 3);
                CountDownLatch start = new CountDownLatch(1);
                Future<PageChunkSplit> allocation = executor.submit(() -> {
                    start.await();
                    return chunk.requestPages(1);
                });
                Future<Boolean> retirement = executor.submit(() -> {
                    start.await();
                    return chunk.tryRetire();
                });
                start.countDown();
                PageChunkSplit pages = allocation.get(5, TimeUnit.SECONDS);
                try {
                    boolean retired = retirement.get(5, TimeUnit.SECONDS);
                    assertEquals(pages == null, retired, "allocation and retirement must exclude each other");
                    if (retired) {
                        assertNull(chunk.requestPages(1));
                    } else {
                        assertFalse(chunk.tryRetire());
                    }
                } finally {
                    if (pages != null) {
                        pages.free();
                    }
                }
            }
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private static PooledByteBuf pooled(BufferPool pool, int size) {
        Buffer target = pool.requestBuffer(size, ByteBuffer::allocate);
        PooledByteBuf buffer = PooledByteBuf.RECYCLER.get();
        buffer.initBuffer(ByteBufUtils.POOLED_HEAP_ALLOCATOR, size, size, target, pool);
        return buffer;
    }
}
