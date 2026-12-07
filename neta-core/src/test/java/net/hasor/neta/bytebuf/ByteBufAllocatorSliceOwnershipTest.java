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

public class ByteBufAllocatorSliceOwnershipTest {
    @Test
    public void sliceKeepsDirectSourceAliveWithoutCopying() {
        ByteBuffer storage = SmallBufferCache.allocDirect(8);
        assertTrue(SmallBufferCache.freeDirect(storage));
        ByteBuf source = ByteBufUtils.UNPOOLED_DIRECT_ALLOCATOR.buffer(8);
        source.writeBytes(new byte[] { 0x10, 0x20, 0x30, 0x40, 0x50, 0x60 });
        source.markWriter();

        ByteBuf slice = source.slice(1, 4);
        assert slice.isDirect();
        storage.put(2, (byte) 0x33);
        source.release();

        assert !source.isFree();
        assert slice.readByte() == 0x20;
        assert slice.readByte() == 0x33;
        assert slice.readByte() == 0x40;
        assert slice.readByte() == 0x50;

        slice.release();
        assert source.isFree();
    }

    @Test
    public void sliceUsesAbsoluteSourceOffsets() {
        ByteBuf source = ByteBufUtils.UNPOOLED_DIRECT_ALLOCATOR.buffer(8);
        source.writeBytes(new byte[] { 0x10, 0x20, 0x30, 0x40, 0x50, 0x60 });
        source.markWriter();
        source.skipReadableBytes(1);

        ByteBuf slice = source.slice(1, 3);
        source.skipReadableBytes(2);
        source.release();

        assert slice.readByte() == 0x30;
        assert slice.readByte() == 0x40;
        assert slice.readByte() == 0x50;

        slice.release();
        assert source.isFree();
    }

    @Test
    public void sliceReusesHeapBackedSliceStorage() {
        ByteBuf source = ByteBufUtils.UNPOOLED_HEAP_ALLOCATOR.buffer(8);
        source.writeBytes(new byte[] { 0x10, 0x20, 0x30, 0x40, 0x50, 0x60 });
        source.markWriter();
        ByteBuf first = source.slice(1, 4);
        ByteBuf second = first.slice(1, 2);

        ((AutoArrayByteBuf) source).target[2] = 0x33;
        source.release();
        first.release();

        assert !source.isFree();
        assert second.readByte() == 0x33;
        assert second.readByte() == 0x40;

        second.release();
        assert source.isFree();
    }

    @Test
    public void rangeCopyDoesNotShareSourceStorage() {
        ByteBuf source = ByteBufUtils.UNPOOLED_HEAP_ALLOCATOR.buffer(8);
        source.writeBytes(new byte[] { 0x10, 0x20, 0x30, 0x40 });
        source.markWriter();

        ByteBuf copy = source.copy(1, 2);
        ((AutoArrayByteBuf) source).target[1] = 0x55;
        source.release();

        assert copy.readByte() == 0x20;
        assert copy.readByte() == 0x30;
        copy.release();
    }
}
