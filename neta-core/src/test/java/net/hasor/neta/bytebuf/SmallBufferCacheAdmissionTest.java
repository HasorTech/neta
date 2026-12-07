/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.bytebuf;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

public class SmallBufferCacheAdmissionTest {
    private static final int  BUFFER_SIZE = 128;
    private static final int  ALLOCATIONS = 512;
    private static final long MARKER      = 0x536d616c6c427566L;

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @Timeout(value = 15, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void trimTransfersReleasedStorageOnce(boolean direct) throws Exception {
        ByteBufAllocator allocator = allocator(direct);
        ExecutorService producer = Executors.newSingleThreadExecutor();
        List<ByteBuf> held = new ArrayList<>();

        try {
            // Drain existing shared entries so the producer has room to publish.
            holdBuffers(allocator, held);
            producer.submit(() -> {
                ByteBuf buffer = allocator.buffer(BUFFER_SIZE);
                try {
                    writePayload(buffer);
                } finally {
                    buffer.release();
                }
                SmallBufferCache.trimCurrentThread();
            }).get(3, TimeUnit.SECONDS);

            ByteBuf received = allocator.buffer(BUFFER_SIZE);
            held.add(received);
            assertPayload(received);

            producer.submit(SmallBufferCache::trimCurrentThread).get(3, TimeUnit.SECONDS);
            ByteBuf next = allocator.buffer(BUFFER_SIZE);
            held.add(next);
            next.writeInt64(~MARKER);
            assertEquals(MARKER, received.getInt64(0), "the second trim republished live storage");
        } finally {
            producer.shutdownNow();
            releaseBuffers(held);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @Timeout(value = 15, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void localOverflowTransfersPayloadToAnotherThread(boolean direct) throws Exception {
        ByteBufAllocator allocator = allocator(direct);
        ExecutorService producer = Executors.newSingleThreadExecutor();
        List<ByteBuf> held = new ArrayList<>();

        try {
            holdBuffers(allocator, held);
            producer.submit(() -> {
                List<ByteBuf> returned = new ArrayList<>();
                try {
                    holdBuffers(allocator, returned);
                    for (ByteBuf buffer : returned) {
                        writePayload(buffer);
                    }
                } finally {
                    releaseBuffers(returned);
                }
            }).get(3, TimeUnit.SECONDS);

            ByteBuf received = allocator.buffer(BUFFER_SIZE);
            held.add(received);
            assertPayload(received);
        } finally {
            producer.shutdownNow();
            releaseBuffers(held);
        }
    }

    @Test
    @Timeout(value = 15, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void concurrentTrimsRetainExactlyTheSharedCapacity() throws Exception {
        int sharedCapacity = 64;
        int producers = 8;
        ExecutorService executor = Executors.newFixedThreadPool(producers);
        try {
            // Drain both levels for this size on the consumer thread.
            for (int i = 0; i < ALLOCATIONS; i++) {
                SmallBufferCache.allocHeap(BUFFER_SIZE);
            }

            // Repeat after draining to check that every consumed entry returns its slot.
            for (int round = 0; round < 8; round++) {
                Set<byte[]> returned = new HashSet<>();
                CyclicBarrier ready = new CyclicBarrier(producers);
                List<Future<Void>> trims = new ArrayList<>();
                for (int producer = 0; producer < producers; producer++) {
                    List<byte[]> buffers = new ArrayList<>();
                    for (int i = 0; i < sharedCapacity; i++) {
                        byte[] buffer = new byte[BUFFER_SIZE];
                        returned.add(buffer);
                        buffers.add(buffer);
                    }

                    trims.add(executor.submit(() -> {
                        buffers.forEach(SmallBufferCache::freeHeap);
                        ready.await(3, TimeUnit.SECONDS);
                        SmallBufferCache.trimCurrentThread();
                        return null;
                    }));
                }
                for (Future<Void> trim : trims) {
                    trim.get(3, TimeUnit.SECONDS);
                }

                // Only 64 distinct returned arrays may be visible to the consumer.
                for (int i = 0; i < sharedCapacity; i++) {
                    assertTrue(returned.remove(SmallBufferCache.allocHeap(BUFFER_SIZE)));
                }
                assertFalse(returned.contains(SmallBufferCache.allocHeap(BUFFER_SIZE)));
            }
        } finally {
            executor.shutdownNow();
        }
    }

    private static ByteBufAllocator allocator(boolean direct) {
        return direct ? ByteBufUtils.UNPOOLED_DIRECT_ALLOCATOR : ByteBufUtils.UNPOOLED_HEAP_ALLOCATOR;
    }

    private static void holdBuffers(ByteBufAllocator allocator, List<ByteBuf> held) {
        for (int i = 0; i < ALLOCATIONS; i++) {
            held.add(allocator.buffer(BUFFER_SIZE));
        }
    }

    private static void releaseBuffers(List<ByteBuf> held) {
        for (ByteBuf buffer : held) {
            buffer.release();
        }
    }

    private static void writePayload(ByteBuf buffer) {
        buffer.writeInt64(MARKER);
        for (int i = Long.BYTES; i < BUFFER_SIZE; i++) {
            buffer.writeByte((byte) (i * 31 + 7));
        }
    }

    private static void assertPayload(ByteBuf buffer) {
        buffer.skipWritableBytes(BUFFER_SIZE).markWriter();
        assertEquals(MARKER, buffer.getInt64(0), "the consumer did not receive the producer's storage");
        for (int i = Long.BYTES; i < BUFFER_SIZE; i++) {
            assertEquals((byte) (i * 31 + 7), buffer.getByte(i));
        }
    }

    @Test
    public void test_trimSmallBufferCache_reusableAfterTrim() {
        // After trimming, allocations should still work normally
        for (int i = 0; i < 5; i++) {
            byte[] buf = SmallBufferCache.allocHeap(64);
            SmallBufferCache.freeHeap(buf);
        }
        SmallBufferCache.trimCurrentThread();

        // Allocate again — should get new (or L2) buffers
        byte[] buf = SmallBufferCache.allocHeap(64);
        assert buf != null;
        assert buf.length == 64;
        SmallBufferCache.freeHeap(buf);
    }
}
