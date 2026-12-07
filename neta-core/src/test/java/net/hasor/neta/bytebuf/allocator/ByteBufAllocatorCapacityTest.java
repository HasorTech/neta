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
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class ByteBufAllocatorCapacityTest {
    @Test
    public void testAllocator_initCapacityExceedsMax() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> {
            ByteBufAllocator.DEFAULT.buffer(100, 50);
        });
    }

    @Test
    public void testAllocator_equalCapacity() {
        // Use heapBuffer which creates AutoArrayByteBuf with exact capacity
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(100, 100);
        assert buf.capacity() == 100;
        buf.release();
    }
}
