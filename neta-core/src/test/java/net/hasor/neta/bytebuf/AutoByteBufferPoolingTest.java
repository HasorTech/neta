/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf;
import java.nio.ByteBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import static org.junit.jupiter.api.Assertions.*;

/** 小缓冲扩容、替换与切片使用存储档位，同时保持逻辑容量及物理计量。 */
class AutoByteBufferPoolingTest {
    @RegisterExtension
    final ByteBufTestResources resources = new ByteBufTestResources();

    @Test
    void growthUsesNormalizedStorageWithoutExpandingLogicalCapacity() {
        long before = ByteBufAllocator.DEFAULT.metric().directActiveBytes();
        ByteBuf buffer = this.resources.own(ByteBufAllocator.DEFAULT.directBuffer(4, 13));
        byte[] expected = { 1, 2, 3, 4, 5, 6, 7, 8, 9 };

        // 申请 13 字节的逻辑容量时，底层使用可归还缓存的 16 字节档位。
        buffer.writeBytes(expected);

        assertEquals(13, buffer.capacity());
        assertEquals(16, ByteBufAllocator.DEFAULT.metric().directActiveBytes() - before);
        buffer.markWriter();
        byte[] actual = new byte[expected.length];
        assertEquals(actual.length, buffer.readBytes(actual));
        assertArrayEquals(expected, actual);
    }

    @Test
    void replacementKeepsLogicalShrinkAndRemainingData() {
        long before = ByteBufAllocator.DEFAULT.metric().directActiveBytes();
        AutoByteBuffer buffer = this.buffer(64, 1000, 13);
        byte[] expected = new byte[26];

        for (int i = 0; i < expected.length; i++) {
            expected[i] = (byte) i;
        }
        buffer.writeBytes(expected);
        buffer.markWriter();
        assertEquals(13, buffer.readBytes(new byte[13]));

        // 剩余 13 字节需要 26 字节逻辑容量，物理存储按 32 字节分档。
        buffer.markReader();

        assertEquals(26, buffer.capacity());
        assertEquals(32, ByteBufAllocator.DEFAULT.metric().directActiveBytes() - before);
        byte[] actual = new byte[13];
        assertEquals(actual.length, buffer.readBytes(actual));
        for (int i = 0; i < actual.length; i++) {
            assertEquals(expected[i + 13], actual[i]);
        }
    }

    @Test
    void growingWithinStorageClassReusesExistingMemory() {
        long before = ByteBufAllocator.DEFAULT.metric().directActiveBytes();
        AutoByteBuffer buffer = this.buffer(8, 100, 5);
        buffer.writeBytes(new byte[8]);
        buffer.markWriter();
        assertEquals(8, buffer.readBytes(new byte[8]));
        buffer.markReader();

        assertEquals(5, buffer.capacity());
        assertEquals(8, ByteBufAllocator.DEFAULT.metric().directActiveBytes() - before);

        ByteBuffer storage = SmallBufferCache.allocDirect(16);
        storage.put(5, (byte) -1);
        storage.put(10, (byte) -1);
        assertTrue(SmallBufferCache.freeDirect(storage));
        buffer.writeBytes(new byte[] { 1, 2, 3, 4, 5, 6 });

        assertEquals(10, buffer.capacity());
        assertEquals(6, storage.get(5));

        // 逻辑容量从 10 增至 15，已有 16 字节存储足够，不再申请或释放。
        buffer.writeBytes(new byte[] { 7, 8, 9, 10, 11 });

        assertEquals(15, buffer.capacity());
        assertEquals(11, storage.get(10));
        buffer.markWriter();
        byte[] actual = new byte[11];
        assertEquals(actual.length, buffer.readBytes(actual));
        assertArrayEquals(new byte[] { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11 }, actual);
    }

    @Test
    void sliceTracksPhysicalStorageAndPreservesLogicalLength() {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long before = metric.directActiveBytes();
        ByteBuf source = this.resources.own(ByteBufAllocator.DEFAULT.directBuffer(16));
        byte[] expected = { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13 };
        source.writeBytes(expected);
        source.markWriter();

        // 切下的 13 字节数据由独占的 16 字节存储承载，计量包含其真实占用。
        ByteBuf slice = this.resources.own(source.sliceOff(13));
        assertEquals(13, slice.capacity());
        assertEquals(32, metric.directActiveBytes() - before);
        byte[] actual = new byte[13];
        assertEquals(actual.length, slice.readBytes(actual));
        assertArrayEquals(expected, actual);
        assertEquals(0, source.readableBytes());
    }

    @Test
    void copyPreservesLogicalCapacityAndReusesPooledStorage() {
        long before = ByteBufAllocator.DEFAULT.metric().directActiveBytes();
        AutoByteBuffer source = this.buffer(64, 1000, 13);
        byte[] expected = new byte[26];

        for (int i = 0; i < expected.length; i++) {
            expected[i] = (byte) i;
        }
        source.writeBytes(expected);
        source.markWriter();
        assertEquals(13, source.readBytes(new byte[13]));
        source.markReader();

        assertEquals(26, source.capacity());
        assertEquals(32, ByteBufAllocator.DEFAULT.metric().directActiveBytes() - before);

        ByteBuffer cached = SmallBufferCache.allocDirect(32);
        assertTrue(SmallBufferCache.freeDirect(cached));

        // 副本保持逻辑边界，使用缓存的独占存储，并保留剩余数据与独立读位置。
        AutoByteBuffer copy = this.resources.own(source.copy());
        assertEquals(source.capacity(), copy.capacity());
        cached.put(0, (byte) 91);

        assertEquals(91, copy.getByte(0));
        assertEquals(expected[13], source.getByte(0));
        cached.put(0, expected[13]);
        assertEquals(13, copy.readableBytes());
        byte[] actual = new byte[13];
        assertEquals(actual.length, copy.readBytes(actual));
        for (int i = 0; i < actual.length; i++) {
            assertEquals(expected[i + 13], actual[i]);
        }
        assertEquals(13, source.readableBytes());
    }

    private AutoByteBuffer buffer(int initialCapacity, int maxCapacity, int step) {
        AutoByteBuffer buffer = this.resources.own(AutoByteBuffer.RECYCLER.get());
        ByteBuffer storage = ByteBuffer.allocateDirect(initialCapacity);
        buffer.initBuffer(ByteBufAllocator.DEFAULT, maxCapacity, step, storage);
        buffer.initMetricTracking(ByteBufAllocator.DEFAULT.metric(), true, storage.capacity());
        return buffer;
    }
}
