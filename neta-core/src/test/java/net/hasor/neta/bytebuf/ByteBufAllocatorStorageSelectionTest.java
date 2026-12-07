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
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ByteBufAllocatorStorageSelectionTest {
    @Test
    public void heapBuffer_default() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer();
        assert buf != null;
        assert !buf.isDirect();
        buf.free();
    }

    @Test
    public void heapBuffer_withCapacity() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(256);
        assert buf.capacity() == 256;
        assert !buf.isDirect();
        buf.free();
    }

    @Test
    public void heapBuffer_withInitAndMaxCapacity() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(64, 256);
        assert buf.capacity() == 64;
        assert !buf.isDirect();
        buf.free();
    }

    @Test
    public void heapBuffer_isAutoArrayByteBuf() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(64);
        assert buf.toString().startsWith("AutoArrayByteBuf[") : "heap buffer should be AutoArrayByteBuf";
        buf.free();
    }

    @Test
    public void fixedSmallHeapBuffer_normalizesReusableStorage() {
        AutoArrayByteBuf buf = (AutoArrayByteBuf) ByteBufUtils.UNPOOLED_HEAP_ALLOCATOR.buffer(25);
        assert buf.capacity() == 25;
        assert buf.writableBytes() == 25;
        byte[] storage = buf.target;
        assert storage.length == 32;
        buf.free();

        byte[] cached = SmallBufferCache.allocHeap(32);
        assert cached == storage;
        SmallBufferCache.freeHeap(cached);
    }

    @Test
    public void directBuffer_default() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.directBuffer();
        assert buf != null;
        assert buf.isDirect();
        buf.free();
    }

    @Test
    public void directBuffer_withCapacity() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.directBuffer(128);
        assert buf.capacity() == 128;
        assert buf.isDirect();
        buf.free();
    }

    @Test
    public void directBuffer_withInitAndMaxCapacity() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.directBuffer(32, 128);
        assert buf.capacity() == 32;
        assert buf.isDirect();
        buf.free();
    }

    @Test
    public void directBuffer_isAutoByteBuffer() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.directBuffer(64);
        assert buf.toString().startsWith("AutoByteBuffer[") : "direct buffer should be AutoByteBuffer";
        buf.free();
    }

    @Test
    public void fixedSmallDirectBuffer_normalizesReusableStorage() {
        ByteBuffer storage = SmallBufferCache.allocDirect(32);
        assertTrue(SmallBufferCache.freeDirect(storage));
        ByteBuf buf = ByteBufUtils.UNPOOLED_DIRECT_ALLOCATOR.buffer(25);
        assert buf.capacity() == 25;
        assert buf.writableBytes() == 25;
        buf.writeByte((byte) 91);
        assert storage.get(0) == 91;
        buf.free();

        ByteBuffer cached = SmallBufferCache.allocDirect(32);
        assert cached == storage;
        SmallBufferCache.freeDirect(cached);
    }

    @Test
    public void heapAllocator_jvmBuffer_returnsHeapByteBuffer() {
        ByteBufAllocator alloc = ByteBufUtils.UNPOOLED_HEAP_ALLOCATOR;
        ByteBuffer jvmBuf = alloc.jvmBuffer(64);
        assert jvmBuf != null;
        assert !jvmBuf.isDirect();
        assert jvmBuf.capacity() == 64;
    }

    @Test
    public void directAllocator_jvmBuffer_returnsDirectByteBuffer() {
        ByteBufAllocator alloc = ByteBufUtils.UNPOOLED_DIRECT_ALLOCATOR;
        ByteBuffer jvmBuf = alloc.jvmBuffer(64);
        assert jvmBuf != null;
        assert jvmBuf.isDirect();
        assert jvmBuf.capacity() == 64;
    }

    @Test
    public void heapBuffer_fromDirectAllocator_isStillHeap() {
        // heapBuffer() always uses UNPOOLED_HEAP_ALLOCATOR regardless of allocator type
        ByteBufAllocator alloc = ByteBufUtils.UNPOOLED_DIRECT_ALLOCATOR;
        ByteBuf buf = alloc.heapBuffer(64);
        assert !buf.isDirect() : "heapBuffer should always be heap";
        buf.free();
    }

    @Test
    public void directBuffer_fromHeapAllocator_isStillDirect() {
        // directBuffer() always uses UNPOOLED_DIRECT_ALLOCATOR
        ByteBufAllocator alloc = ByteBufUtils.UNPOOLED_HEAP_ALLOCATOR;
        ByteBuf buf = alloc.directBuffer(64);
        assert buf.isDirect() : "directBuffer should always be direct";
        buf.free();
    }

    @Test
    public void heapBuffer_autoExpand_withinMaxCapacity() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(4, 64);
        assert buf.capacity() == 4;

        // Write more than initial capacity
        buf.writeBytes(new byte[] { 1, 2, 3, 4 });
        buf.writeBytes(new byte[] { 5, 6, 7, 8 }); // triggers expansion
        buf.markWriter();

        assert buf.readByte() == 1;
        assert buf.readByte() == 2;
        assert buf.readByte() == 3;
        assert buf.readByte() == 4;
        assert buf.readByte() == 5;
        assert buf.readByte() == 6;
        assert buf.readByte() == 7;
        assert buf.readByte() == 8;
        buf.free();
    }

    @Test
    public void directBuffer_autoExpand_withinMaxCapacity() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.directBuffer(4, 64);
        assert buf.capacity() == 4;

        buf.writeBytes(new byte[] { 1, 2, 3, 4 });
        buf.writeBytes(new byte[] { 5, 6, 7, 8 }); // triggers expansion
        buf.markWriter();

        assert buf.readByte() == 1;
        assert buf.readByte() == 2;
        // just verify it didn't crash — internal expansion works
        buf.free();
    }
}
