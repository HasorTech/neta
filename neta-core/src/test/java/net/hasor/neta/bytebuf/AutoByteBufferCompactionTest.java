/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf;
import java.nio.BufferOverflowException;
import java.nio.ByteBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import static org.junit.jupiter.api.Assertions.*;

/** 容量不变时复用直接内存，保留已提交与尚未提交的数据边界。 */
class AutoByteBufferCompactionTest {
    @RegisterExtension
    final ByteBufTestResources resources = new ByteBufTestResources();

    @Test
    void consumingAndMarkingRepeatedlyDoesNotReallocateSameCapacity() {
        // 容量与增长步长都为 1 KiB；每轮读完后仍需保持同样的可写空间。
        CountingAllocator allocator = new CountingAllocator();
        AutoByteBuffer buffer = this.buffer(allocator);
        byte[] expected = { 1, 2, 3, 4 };

        for (int i = 0; i < 64; i++) {
            buffer.writeBytes(expected);
            buffer.markWriter();
            byte[] actual = new byte[expected.length];
            assertEquals(actual.length, buffer.readBytes(actual));
            assertArrayEquals(expected, actual);
            buffer.markReader();

            assertEquals(0, buffer.readableBytes());
            assertEquals(1024, buffer.capacity());
        }
        assertEquals(1, allocator.allocations);
    }

    @Test
    void partialCompactionPreservesUncommittedWriterBytes() {
        // 前八字节已提交，后四字节尚未提交；读掉前四字节后压缩剩余窗口。
        CountingAllocator allocator = new CountingAllocator();
        AutoByteBuffer buffer = this.buffer(allocator);
        buffer.writeBytes(new byte[] { 1, 2, 3, 4, 5, 6, 7, 8 });
        buffer.markWriter();
        buffer.writeBytes(new byte[] { 9, 10, 11, 12 });
        byte[] prefix = new byte[4];
        assertEquals(4, buffer.readBytes(prefix));
        buffer.markReader();

        // 已提交边界保持不变，未提交内容只在再次 markWriter 后可读。
        assertEquals(4, buffer.readableBytes());
        byte[] committed = new byte[4];
        assertEquals(4, buffer.readBytes(committed));
        assertArrayEquals(new byte[] { 5, 6, 7, 8 }, committed);
        assertEquals(0, buffer.readableBytes());
        buffer.markWriter();
        byte[] remaining = new byte[4];
        assertEquals(4, buffer.readBytes(remaining));
        assertArrayEquals(new byte[] { 9, 10, 11, 12 }, remaining);
        assertEquals(1024, buffer.capacity());
        assertEquals(1, allocator.allocations);
    }

    @Test
    void normalizedSmallStorageKeepsItsLogicalWriteLimit() {
        // 逻辑上限 13 字节，分配器已使用 16 字节存储档位。
        ByteBuffer storage = SmallBufferCache.allocDirect(16);
        assertTrue(SmallBufferCache.freeDirect(storage));
        ByteBuf buffer = this.resources.own(ByteBufAllocator.DEFAULT.directBuffer(13));
        byte[] expected = new byte[13];

        for (int i = 0; i < expected.length; i++) {
            expected[i] = (byte) i;
        }
        buffer.writeBytes(expected);
        buffer.markWriter();
        byte[] actual = new byte[expected.length];
        assertEquals(actual.length, buffer.readBytes(actual));
        buffer.markReader();

        // 保留已有档位，不扩大声明的写入上限，也不改变再次写读的内容。
        assertEquals(13, buffer.capacity());
        storage.put(0, (byte) -1);

        assertEquals(13, buffer.writableBytes());
        assertEquals(expected.length, buffer.writeBytes(expected));
        assertEquals(expected[0], storage.get(0));
        assertThrows(BufferOverflowException.class, () -> buffer.writeByte((byte) 14));
        buffer.markWriter();

        assertEquals(actual.length, buffer.readBytes(actual));
        assertArrayEquals(expected, actual);
    }

    private AutoByteBuffer buffer(CountingAllocator allocator) {
        AutoByteBuffer buffer = this.resources.own(AutoByteBuffer.RECYCLER.get());
        buffer.initBuffer(allocator, 1024, 1024, allocator.jvmBuffer(1024));
        return buffer;
    }

    private static final class CountingAllocator extends BasicByteBufAllocator {
        private int allocations;

        private CountingAllocator() {
            super(false, 1024, 1024);
        }

        @Override
        public boolean isDirect() {
            return true;
        }

        @Override
        public ByteBuffer jvmBuffer(int capacity) {
            this.allocations++;
            return ByteBuffer.allocateDirect(capacity);
        }
    }
}
