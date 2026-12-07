/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.bytebuf.allocator;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class BufferPoolStorageTypeTest {
    @Test
    public void heapAndDirectAllocatorsNeverShareBackingStorage() {
        for (int i = 0; i < 16; i++) {
            ByteBuf heap = ByteBufUtils.POOLED_HEAP_ALLOCATOR.pooledBuffer(4096);
            ByteBuf direct = ByteBufUtils.POOLED_DIRECT_ALLOCATOR.pooledBuffer(4096);

            try {
                assertFalse(heap.isDirect(), "heap allocator returned direct storage");
                assertTrue(direct.isDirect(), "direct allocator returned heap storage");
                heap.writeByte((byte) 11);
                heap.markWriter();
                direct.writeByte((byte) 22);
                direct.markWriter();

                assertEquals(11, heap.getByte(0));
                assertEquals(22, direct.getByte(0));
            } finally {
                heap.release();
                direct.release();
            }
        }
    }
}
