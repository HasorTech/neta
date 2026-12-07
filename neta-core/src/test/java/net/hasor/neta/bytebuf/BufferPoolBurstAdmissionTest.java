/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.bytebuf;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Timeout;

public class BufferPoolBurstAdmissionTest {
    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void coldHeapBurstUsesAvailablePagesBeforeRejecting() throws Exception {
        verifyBurst(ByteBuffer::allocate, 1);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void coldDirectBurstUsesAvailablePagesBeforeRejecting() throws Exception {
        verifyBurst(ByteBuffer::allocateDirect, 1);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void coldHeapBurstDoesNotCreateRedundantChunks() throws Exception {
        verifyBurst(ByteBuffer::allocate, -1);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void coldDirectBurstDoesNotCreateRedundantChunks() throws Exception {
        verifyBurst(ByteBuffer::allocateDirect, -1);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void failedBackingAllocationDoesNotKeepTheAdmissionLock() throws Exception {
        BufferPool pool = new BufferPool(256, 1, 4);
        IllegalStateException failure = new IllegalStateException("backing allocation failed");
        assertSame(failure, assertThrows(IllegalStateException.class, () -> pool.requestBuffer(256, size -> {
            throw failure;
        })));
        assertEquals(0, pool.getMemCapacity());
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<?> successor = executor.submit(() -> {
                Buffer buffer = pool.requestBuffer(4096, ByteBuffer::allocate);
                try {
                    buffer.put(4095, (byte) 37);
                    assertEquals(37, buffer.get(4095));
                } finally {
                    buffer.free();
                }
            });
            successor.get(5, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private static void verifyBurst(BufferAllocator allocator, int maxChunks) throws Exception {
        int workers = 16;
        ExecutorService executor = Executors.newFixedThreadPool(workers);
        int rejected = 0;

        try {
            for (int round = 0; round < 64; round++) {
                BufferPool pool = new BufferPool(256, maxChunks, 4);
                CyclicBarrier start = new CyclicBarrier(workers + 1);
                List<Future<Buffer>> allocations = new ArrayList<>();
                List<Buffer> owned = new ArrayList<>();

                try {
                    for (int i = 0; i < workers; i++) {
                        final byte marker = (byte) i;
                        allocations.add(executor.submit(() -> {
                            start.await(5, TimeUnit.SECONDS);
                            try {
                                Buffer buffer = pool.requestBuffer(256, allocator);
                                buffer.put(0, marker);
                                return buffer;
                            } catch (OutOfMemoryPoolException failure) {
                                return null;
                            }
                        }));
                    }
                    start.await(5, TimeUnit.SECONDS);
                    for (int i = 0; i < workers; i++) {
                        Buffer buffer = allocations.get(i).get(5, TimeUnit.SECONDS);
                        if (buffer == null) {
                            rejected++;
                        } else {
                            owned.add(buffer);
                        }
                    }
                    for (int i = 0; i < workers; i++) {
                        Buffer buffer = allocations.get(i).get();
                        if (buffer != null) {
                            assertEquals((byte) i, buffer.get(0), "concurrent buffers overlap");
                        }
                    }

                    assertEquals(maxChunks == 1 ? 4096 : -1, pool.getMemMaxCapacity(), "chunk budget changed");
                    assertEquals(4096, pool.getMemCapacity(), "burst allocated beyond its budget");
                } finally {
                    for (Buffer buffer : owned) {
                        buffer.free();
                    }
                }

                Buffer allPages = pool.requestBuffer(4096, allocator);
                try {
                    allPages.put(4095, (byte) 91);
                    assertEquals(91, allPages.get(4095));
                    if (maxChunks == 1) {
                        assertThrows(OutOfMemoryPoolException.class, () -> pool.requestBuffer(256, allocator));
                    }
                } finally {
                    allPages.free();
                }
            }
            assertEquals(0, rejected, "requests rejected despite enough pages in the only chunk");
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS), "allocation workers did not stop");
        }
    }
}
