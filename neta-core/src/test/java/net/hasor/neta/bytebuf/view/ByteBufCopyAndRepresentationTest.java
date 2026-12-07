/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf.view;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import org.junit.jupiter.api.Test;

public class ByteBufCopyAndRepresentationTest {
    @Test
    public void asByteArray_returnsFullBufferContent() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        buf.writeBytes(new byte[] { 10, 20, 30, 40, 50 });
        buf.markWriter();

        buf.readByte(); // advance reader to 1
        buf.markReader();

        byte[] arr = buf.asByteArray();
        // asByteArray returns from markedReaderIndex to markedWriterIndex
        assert arr.length == 4 : "expected length 4, got " + arr.length;
        assert arr[0] == 20;
        assert arr[1] == 30;
        assert arr[2] == 40;
        assert arr[3] == 50;
        buf.free();
    }

    @Test
    public void emptyByteBuf_isSpecial() {
        ByteBuf empty = ByteBuf.EMPTY;
        assert empty.capacity() == 0;
        assert empty.readableBytes() == 0;
        assert empty.writableBytes() == 0;

        // retain/release should be no-op
        assert empty.retain() == empty;
        assert empty.retain(5) == empty;
        assert !empty.release();
        assert !empty.release(5);

        // free and close should be no-op
        empty.free();
        try {
            empty.close();
        } catch (Exception e) {
            assert false : "EMPTY close should not throw";
        }
    }

    @Test
    public void toString_containsExpectedFormat() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        buf.writeBytes(new byte[] { 1, 2, 3 });
        buf.markWriter();
        buf.readByte();

        String str = buf.toString();
        assert str.contains("rMark=") : "toString should contain rMark=";
        assert str.contains("rIndex=") : "toString should contain rIndex=";
        assert str.contains("wMark=") : "toString should contain wMark=";
        assert str.contains("wIndex=") : "toString should contain wIndex=";
        assert str.contains("capacity=") : "toString should contain capacity=";
        buf.free();
    }

    @Test
    public void directBuffer_copy() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.directBuffer(16);
        buf.writeBytes(new byte[] { 10, 20, 30 });
        buf.markWriter();

        ByteBuf copy = buf.copy();
        assert copy.isDirect();
        assert copy.readByte() == 10;
        assert copy.readByte() == 20;
        assert copy.readByte() == 30;

        // modifying copy shouldn't affect original
        buf.readByte(); // advance original reader
        assert buf.readByte() == 20;

        copy.free();
        buf.free();
    }
}
