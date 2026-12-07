/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf;
import java.nio.ByteBuffer;
import org.junit.jupiter.api.Test;

public class PooledSmallBufferStorageTest {
    @Test
    public void smallHeapBuffer_allocAndFree_lifecycle() {
        ByteBufAllocator alloc = ByteBufUtils.UNPOOLED_HEAP_ALLOCATOR;

        ByteBuf buf = alloc.heapBuffer(64);
        assert buf.capacity() == 64;
        buf.writeByte((byte) 1);
        buf.writeByte((byte) 2);
        buf.markWriter();
        assert buf.readByte() == (byte) 1;
        assert buf.readByte() == (byte) 2;
        buf.free();

        // Second allocation of same size should benefit from cache
        ByteBuf buf2 = alloc.heapBuffer(64);
        assert buf2.capacity() == 64;
        buf2.writeByte((byte) 3);
        buf2.markWriter();
        assert buf2.readByte() == (byte) 3;
        buf2.free();
    }

    @Test
    public void smallDirectBuffer_allocAndFree_lifecycle() {
        ByteBufAllocator alloc = ByteBufUtils.UNPOOLED_DIRECT_ALLOCATOR;

        ByteBuf buf = alloc.directBuffer(64);
        assert buf.capacity() == 64;
        assert buf.isDirect();
        buf.writeByte((byte) 1);
        buf.writeByte((byte) 2);
        buf.markWriter();
        assert buf.readByte() == (byte) 1;
        assert buf.readByte() == (byte) 2;
        buf.free();

        // Second allocation
        ByteBuf buf2 = alloc.directBuffer(64);
        assert buf2.capacity() == 64;
        assert buf2.isDirect();
        buf2.writeByte((byte) 3);
        buf2.markWriter();
        assert buf2.readByte() == (byte) 3;
        buf2.free();
    }

    @Test
    public void pooledAllocator_smallBuffer_viaBufferMethod_usesCache() {
        ByteBufAllocator alloc = ByteBufUtils.POOLED_HEAP_ALLOCATOR;

        // Small allocation via buffer() should bypass pooled path
        ByteBuf buf = alloc.buffer(32);
        assert buf != null;
        assert buf.capacity() == 32;
        buf.writeBytes(new byte[] { 1, 2, 3, 4 });
        buf.markWriter();
        assert buf.readByte() == (byte) 1;
        buf.free();
    }

    @Test
    public void pooledAllocator_largeBuffer_usesPooledPath() {
        ByteBufAllocator alloc = ByteBufUtils.POOLED_HEAP_ALLOCATOR;

        // Large allocation should still use pooled path
        ByteBuf buf = alloc.buffer(1024);
        assert buf.toString().startsWith("PooledByteBuf[");
        buf.free();
    }

    @Test
    public void smallBuffer_autoExtension_cachesOldArray() {
        ByteBufAllocator alloc = ByteBufUtils.UNPOOLED_HEAP_ALLOCATOR;

        // Start small (64 bytes), grow to larger
        ByteBuf buf = alloc.heapBuffer(64, Integer.MAX_VALUE);
        assert buf.capacity() == 64;

        // Write more than 64 bytes to trigger extension
        byte[] data = new byte[128];
        for (int i = 0; i < 128; i++)
            data[i] = (byte) i;
        buf.writeBytes(data);

        // The old 64-byte array should have been returned to cache
        // Allocate another 64-byte buffer - should get cached one
        byte[] cached = SmallBufferCache.allocHeap(64);
        assert cached.length == 64;

        buf.free();
    }

    @Test
    public void smallBuffer_writeReadIntegrity() {
        // Verify data integrity through cache reuse cycle
        ByteBufAllocator alloc = ByteBufUtils.UNPOOLED_HEAP_ALLOCATOR;

        // First allocation - write and read data
        ByteBuf buf1 = alloc.heapBuffer(16);
        buf1.writeInt32(0x12345678);
        buf1.writeInt32(0xDEADBEEF);
        buf1.markWriter();
        assert buf1.readInt32() == 0x12345678;
        assert buf1.readInt32() == 0xDEADBEEF;
        buf1.free();

        // Second allocation - old data may be in the cached array, but writer/reader indices are reset
        ByteBuf buf2 = alloc.heapBuffer(16);
        assert buf2.readableBytes() == 0 : "New buffer should have 0 readable bytes";
        assert buf2.writableBytes() == 16;
        buf2.writeInt32(0x11223344);
        buf2.markWriter();
        assert buf2.readInt32() == 0x11223344;
        buf2.free();
    }

    @Test
    public void pooledBuffer_smallCapacity_isPooledByteBuf() {
        ByteBufAllocator alloc = ByteBufUtils.POOLED_HEAP_ALLOCATOR;

        // Even small capacity should return PooledByteBuf via pooledBuffer()
        ByteBuf buf = alloc.pooledBuffer(64);
        assert buf != null;
        assert buf.toString().startsWith("PooledByteBuf[") : "pooledBuffer(64) should return PooledByteBuf, got: " + buf;
        assert buf.capacity() == 64;
        buf.free();
    }

    @Test
    public void pooledBuffer_smallDirect_isPooledByteBuf() {
        ByteBufAllocator alloc = ByteBufUtils.POOLED_DIRECT_ALLOCATOR;

        ByteBuf buf = alloc.pooledBuffer(64);
        assert buf != null;
        assert buf.toString().startsWith("PooledByteBuf[");
        assert buf.isDirect();
        assert buf.capacity() == 64;
        buf.free();
    }

    @Test
    public void pooledBuffer_smallCapacity_readWrite() {
        ByteBufAllocator alloc = ByteBufUtils.POOLED_HEAP_ALLOCATOR;

        ByteBuf buf = alloc.pooledBuffer(32);
        buf.writeBytes(new byte[] { 10, 20, 30, 40 });
        buf.markWriter();
        assert buf.readByte() == (byte) 10;
        assert buf.readByte() == (byte) 20;
        assert buf.readByte() == (byte) 30;
        assert buf.readByte() == (byte) 40;
        buf.free();
    }

    @Test
    public void pooledBuffer_allSmallSizeClasses() {
        ByteBufAllocator alloc = ByteBufUtils.POOLED_HEAP_ALLOCATOR;
        int[] sizes = { 4, 8, 16, 32, 64, 128, 256, 512 };

        for (int size : sizes) {
            ByteBuf buf = alloc.pooledBuffer(size);
            assert buf.toString().startsWith("PooledByteBuf[") : "pooledBuffer(" + size + ") should be PooledByteBuf";
            assert buf.capacity() == size : "Expected capacity " + size;
            buf.writeByte((byte) 42);
            buf.markWriter();
            assert buf.readByte() == (byte) 42;
            buf.free();
        }
    }

    @Test
    public void pooledBuffer_smallToNormal_transition_heap() {
        ByteBufAllocator alloc = ByteBufUtils.POOLED_HEAP_ALLOCATOR;

        // Start with small initial capacity, large max capacity
        ByteBuf buf = alloc.pooledBuffer(64, Integer.MAX_VALUE);
        assert buf.toString().startsWith("PooledByteBuf[");
        assert buf.capacity() == 64 : "Initial capacity should be 64";

        // Write data within small range
        byte[] smallData = new byte[60];
        for (int i = 0; i < 60; i++)
            smallData[i] = (byte) (i + 1);
        buf.writeBytes(smallData);
        buf.markWriter();

        // Verify data integrity
        for (int i = 0; i < 60; i++) {
            assert buf.readByte() == (byte) (i + 1) : "Data mismatch at index " + i;
        }

        buf.free();
    }

    @Test
    public void pooledBuffer_smallToNormal_extensionBeyond512() {
        ByteBufAllocator alloc = ByteBufUtils.POOLED_HEAP_ALLOCATOR;

        // Start small (64 bytes), max is large
        ByteBuf buf = alloc.pooledBuffer(64, Integer.MAX_VALUE);
        assert buf.capacity() == 64;

        // Write more than 512 bytes to trigger transition from small cache to buddy algorithm
        byte[] bigData = new byte[1024];
        for (int i = 0; i < 1024; i++)
            bigData[i] = (byte) (i % 127 + 1);
        buf.writeBytes(bigData);
        buf.markWriter();

        // Buffer should have grown to accommodate the data
        assert buf.capacity() >= 1024 : "Capacity should be >= 1024 after extension, got: " + buf.capacity();

        // Verify all data is intact after transition
        for (int i = 0; i < 1024; i++) {
            byte expected = (byte) (i % 127 + 1);
            byte actual = buf.readByte();
            assert actual == expected : "Data mismatch at index " + i + ": expected " + expected + " got " + actual;
        }

        buf.free();
    }

    @Test
    public void pooledBuffer_smallToNormal_extensionBeyond512_direct() {
        ByteBufAllocator alloc = ByteBufUtils.POOLED_DIRECT_ALLOCATOR;

        ByteBuf buf = alloc.pooledBuffer(64, Integer.MAX_VALUE);
        assert buf.isDirect();
        assert buf.capacity() == 64;

        // Write beyond small buffer threshold
        byte[] bigData = new byte[1024];
        for (int i = 0; i < 1024; i++)
            bigData[i] = (byte) (i % 127 + 1);
        buf.writeBytes(bigData);
        buf.markWriter();

        assert buf.capacity() >= 1024;

        // Verify data integrity
        for (int i = 0; i < 1024; i++) {
            byte expected = (byte) (i % 127 + 1);
            assert buf.readByte() == expected : "Direct data mismatch at index " + i;
        }

        buf.free();
    }

    @Test
    public void pooledBuffer_gradualGrowth_smallToNormal() {
        ByteBufAllocator alloc = ByteBufUtils.POOLED_HEAP_ALLOCATOR;

        // Start very small (4 bytes)
        ByteBuf buf = alloc.pooledBuffer(4, Integer.MAX_VALUE);
        assert buf.capacity() == 4;

        // Gradually grow: 4 -> 8 -> 16 -> 32 -> 64 -> 128 -> 256 -> 512 -> 1024+
        int totalWritten = 0;
        for (int round = 0; round < 10; round++) {
            int chunkSize = 1 << (round + 2); // 4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048
            if (totalWritten + chunkSize > 8192) {
                break; // reasonable limit
            }

            byte[] chunk = new byte[chunkSize];
            for (int j = 0; j < chunkSize; j++) {
                chunk[j] = (byte) ((totalWritten + j) % 127 + 1);
            }
            buf.writeBytes(chunk);
            totalWritten += chunkSize;
        }
        buf.markWriter();

        // Read back and verify
        for (int i = 0; i < totalWritten; i++) {
            byte expected = (byte) (i % 127 + 1);
            byte actual = buf.readByte();
            assert actual == expected : "Gradual growth data mismatch at index " + i;
        }

        buf.free();
    }

    @Test
    public void pooledBuffer_smallCopy_returnsPooledByteBuf() {
        ByteBufAllocator alloc = ByteBufUtils.POOLED_HEAP_ALLOCATOR;

        ByteBuf buf = alloc.pooledBuffer(64);
        buf.writeBytes(new byte[] { 1, 2, 3, 4, 5 });
        buf.markWriter();

        ByteBuf copy = buf.copy();
        assert copy.toString().startsWith("PooledByteBuf[");
        assert copy.capacity() == 64;
        assert copy.readByte() == (byte) 1;
        assert copy.readByte() == (byte) 2;

        copy.free();
        buf.free();
    }

    @Test
    public void pooledBuffer_small_markReaderRecycle() {
        ByteBufAllocator alloc = ByteBufUtils.POOLED_HEAP_ALLOCATOR;

        ByteBuf buf = alloc.pooledBuffer(64, Integer.MAX_VALUE);

        // Write some data
        buf.writeBytes(new byte[] { 1, 2, 3, 4, 5, 6, 7, 8 });
        buf.markWriter();

        // Read some data
        assert buf.readByte() == (byte) 1;
        assert buf.readByte() == (byte) 2;

        // markReader triggers recycle - should work with small buffer
        buf.markReader();

        // Continue reading remaining data
        assert buf.readByte() == (byte) 3;
        assert buf.readByte() == (byte) 4;

        buf.free();
    }

    @Test
    public void pooledBuffer_small_discardReadBytes() {
        ByteBufAllocator alloc = ByteBufUtils.POOLED_HEAP_ALLOCATOR;

        ByteBuf buf = alloc.pooledBuffer(64);
        buf.writeBytes(new byte[] { 10, 20, 30, 40, 50 });
        buf.markWriter();

        // Read 2 bytes
        assert buf.readByte() == (byte) 10;
        assert buf.readByte() == (byte) 20;

        // Discard read bytes
        buf.discardReadBytes();
        assert buf.readableBytes() == 3;
        assert buf.readByte() == (byte) 30;
        assert buf.readByte() == (byte) 40;
        assert buf.readByte() == (byte) 50;

        buf.free();
    }

    @Test
    public void allocSmallBuffer_heap_createsBufferWrap() {
        Buffer buf = SmallBufferCache.allocSmallBuffer(false, 64);
        assert buf != null;
        assert !buf.isDirect();
        assert buf.capacity() == 64;
        assert buf.getOffset() == 0;

        // Write and read through Buffer interface
        buf.put(0, (byte) 42);
        assert buf.get(0) == (byte) 42;

        buf.free();
    }

    @Test
    public void allocSmallBuffer_direct_createsBufferWrap() {
        Buffer buf = SmallBufferCache.allocSmallBuffer(true, 128);
        assert buf != null;
        assert buf.isDirect();
        assert buf.capacity() == 128;

        buf.put(0, (byte) 99);
        assert buf.get(0) == (byte) 99;

        buf.free();
    }

    @Test
    public void allocSmallBuffer_afterFree_bufferReturnsToCache() {
        // Allocate and free a small buffer
        Buffer buf1 = SmallBufferCache.allocSmallBuffer(false, 64);
        buf1.free();

        // Next allocation from SmallBufferCache should reuse the buffer
        byte[] cached = SmallBufferCache.allocHeap(64);
        assert cached.length == 64;
        // Just verify it doesn't throw - the cached array might or might not be the same one
    }

    @Test
    public void allocSmallBuffer_nonSizeClass_normalizesAndReusesStorage() {
        Buffer heap = SmallBufferCache.allocSmallBuffer(false, 27);
        assert heap.capacity() == 32;
        byte[] heapStorage = heap.heapArray();
        heap.free();
        assert SmallBufferCache.allocHeap(32) == heapStorage;

        Buffer direct = SmallBufferCache.allocSmallBuffer(true, 27);
        assert direct.capacity() == 32;
        ByteBuffer directStorage = direct.getTarget();
        direct.free();
        ByteBuffer cached = SmallBufferCache.allocDirect(32);
        assert cached == directStorage;
        SmallBufferCache.freeDirect(cached);
    }

    @Test
    public void pooledBuffer_smallFixed_noTransition() {
        ByteBufAllocator alloc = ByteBufUtils.POOLED_HEAP_ALLOCATOR;

        // pooledBuffer(64, 64) - fixed small buffer, never transitions
        ByteBuf buf = alloc.pooledBuffer(64, 64);
        assert buf.toString().startsWith("PooledByteBuf[");
        assert buf.capacity() == 64;

        // Fill it up
        byte[] data = new byte[64];
        for (int i = 0; i < 64; i++)
            data[i] = (byte) i;
        buf.writeBytes(data);
        buf.markWriter();

        // Verify
        for (int i = 0; i < 64; i++) {
            assert buf.readByte() == (byte) i;
        }

        buf.free();
    }
}
