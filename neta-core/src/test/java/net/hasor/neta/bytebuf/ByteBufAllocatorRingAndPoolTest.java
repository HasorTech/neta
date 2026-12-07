/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf;
import org.junit.jupiter.api.Test;

public class ByteBufAllocatorRingAndPoolTest {
    @Test
    public void ringHeapBuffer_isRingArrayByteBuf() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.ringHeapBuffer(64);
        assert buf.toString().startsWith("RingArrayByteBuf[");
        assert !buf.isDirect();
        assert buf.capacity() == 64;
        buf.free();
    }

    @Test
    public void ringDirectBuffer_isRingByteBuffer() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.ringDirectBuffer(64);
        assert buf.toString().startsWith("RingByteBuffer[");
        assert buf.isDirect();
        assert buf.capacity() == 64;
        buf.free();
    }

    @Test
    public void ringBuffer_dependsOnAllocator() {
        // DEFAULT ring depends on allocator isDirect()
        ByteBuf buf = ByteBufAllocator.DEFAULT.ringBuffer(64);
        assert buf.capacity() == 64;
        buf.free();
    }

    @Test
    public void pooledBuffer_default() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.pooledBuffer();
        assert buf != null;
        buf.free();
    }

    @Test
    public void pooledBuffer_withCapacity() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.pooledBuffer(64);
        assert buf != null;
        assert buf.toString().startsWith("PooledByteBuf[") : "pooled buffer should be PooledByteBuf, got: " + buf;
        buf.free();
    }

    @Test
    public void pooledBuffer_withInitAndMaxCapacity() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.pooledBuffer(32, 128);
        assert buf != null;
        buf.free();
    }

    @Test
    public void unpooledHeapAllocator() {
        ByteBufAllocator alloc = ByteBufUtils.UNPOOLED_HEAP_ALLOCATOR;
        assert !alloc.isDirect();

        ByteBuf buf = alloc.buffer(64);
        assert !buf.isDirect();
        buf.free();
    }

    @Test
    public void unpooledDirectAllocator() {
        ByteBufAllocator alloc = ByteBufUtils.UNPOOLED_DIRECT_ALLOCATOR;
        assert alloc.isDirect();

        ByteBuf buf = alloc.buffer(64);
        assert buf.isDirect();
        buf.free();
    }

    @Test
    public void pooledHeapAllocator() {
        ByteBufAllocator alloc = ByteBufUtils.POOLED_HEAP_ALLOCATOR;
        assert !alloc.isDirect();

        // Small allocations via buffer() use SmallBufferCache for efficiency
        ByteBuf smallBuf = alloc.buffer(64);
        assert smallBuf != null;
        assert !smallBuf.isDirect();
        smallBuf.free();

        // Large allocations use pooled path
        ByteBuf largeBuf = alloc.buffer(1024);
        assert largeBuf.toString().startsWith("PooledByteBuf[");
        largeBuf.free();
    }

    @Test
    public void pooledDirectAllocator() {
        ByteBufAllocator alloc = ByteBufUtils.POOLED_DIRECT_ALLOCATOR;
        assert alloc.isDirect();

        // Small allocations via buffer() use SmallBufferCache for efficiency
        ByteBuf smallBuf = alloc.buffer(64);
        assert smallBuf != null;
        assert smallBuf.isDirect();
        smallBuf.free();

        // Large allocations use pooled path
        ByteBuf largeBuf = alloc.buffer(1024);
        assert largeBuf.toString().startsWith("PooledByteBuf[");
        largeBuf.free();
    }
}
