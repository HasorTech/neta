/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf.view;
import java.nio.ByteBuffer;
import net.hasor.neta.bytebuf.ByteBuf;
import org.junit.jupiter.api.Test;

public class WrappedByteBufOperationsTest {
    @Test
    public void wrapArrayBuffer_basicOperations() {
        ByteBuf buf = ByteBuf.wrap(new byte[] { 10, 20, 30, 40, 50 });
        assert buf.capacity() == 5;
        assert !buf.isDirect();
        assert buf.readableBytes() == 5;

        assert buf.readByte() == 10;
        assert buf.readByte() == 20;
        assert buf.readByte() == 30;
        assert buf.readByte() == 40;
        assert buf.readByte() == 50;
        buf.free();
    }

    @Test
    public void wrapArrayBuffer_asWrite() {
        ByteBuf buf = ByteBuf.wrap(new byte[10], true);
        assert buf.capacity() == 10;
        assert buf.writableBytes() == 10;
        assert buf.readableBytes() == 0;

        buf.writeBytes(new byte[] { 1, 2, 3 });
        buf.markWriter();

        assert buf.readByte() == 1;
        assert buf.readByte() == 2;
        assert buf.readByte() == 3;
        buf.free();
    }

    @Test
    public void wrapByteBuffer_basicOperations() {
        ByteBuf buf = ByteBuf.wrap(ByteBuffer.wrap(new byte[] { 10, 20, 30 }));
        assert buf.capacity() == 3;
        assert buf.readableBytes() == 3;

        assert buf.readByte() == 10;
        assert buf.readByte() == 20;
        assert buf.readByte() == 30;
        buf.free();
    }

    @Test
    public void wrapByteBuffer_direct() {
        ByteBuffer directBuf = ByteBuffer.allocateDirect(8);
        directBuf.put(new byte[] { 1, 2, 3, 4, 5, 6, 7, 8 });
        directBuf.flip();

        ByteBuf buf = ByteBuf.wrap(directBuf);
        assert buf.isDirect();
        assert buf.capacity() == 8;
        assert buf.readByte() == 1;
        assert buf.readByte() == 2;
        buf.free();
    }

    @Test
    public void wrapByteBuffer_sliceOff_heapReturnsHeap() {
        ByteBuf buf = ByteBuf.wrap(ByteBuffer.wrap(new byte[] { 1, 2, 3, 4, 5 }));
        ByteBuf sliced = buf.sliceOff(3);
        assert !sliced.isDirect() : "sliceOff from heap should return heap";
        assert sliced.readByte() == 1;
        assert sliced.readByte() == 2;
        assert sliced.readByte() == 3;
        sliced.free();
        buf.free();
    }

    @Test
    public void wrapByteBuffer_sliceOff_directReturnsDirect() {
        ByteBuffer directBuf = ByteBuffer.allocateDirect(5);
        directBuf.put(new byte[] { 10, 20, 30, 40, 50 });
        directBuf.flip();

        ByteBuf buf = ByteBuf.wrap(directBuf);
        ByteBuf sliced = buf.sliceOff(3);
        assert sliced.isDirect() : "sliceOff from direct should return direct";
        assert sliced.readByte() == 10;
        assert sliced.readByte() == 20;
        assert sliced.readByte() == 30;
        sliced.free();
        buf.free();
    }
}
