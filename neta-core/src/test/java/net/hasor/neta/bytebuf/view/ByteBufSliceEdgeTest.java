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
import net.hasor.neta.bytebuf.ByteBufAllocator;
import org.junit.jupiter.api.Test;

public class ByteBufSliceEdgeTest {
    @Test
    public void sliceOff_zero_returnsEmpty_heapArray() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        ByteBuf sliced = buf.sliceOff(0);
        assert sliced == ByteBuf.EMPTY;
        buf.free();
    }

    @Test
    public void sliceOff_zero_returnsEmpty_wrap() {
        ByteBuf buf = ByteBuf.wrap(new byte[] { 1, 2, 3 });
        ByteBuf sliced = buf.sliceOff(0);
        assert sliced == ByteBuf.EMPTY;
        buf.free();
    }

    @Test
    public void sliceOff_zero_returnsEmpty_wrapByteBuffer() {
        ByteBuf buf = ByteBuf.wrap(ByteBuffer.wrap(new byte[] { 1, 2, 3 }));
        ByteBuf sliced = buf.sliceOff(0);
        assert sliced == ByteBuf.EMPTY;
        buf.free();
    }

    @Test
    public void sliceOff_negativeOffset_throwsIOOBE() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        try {
            buf.sliceOff(-1);
            assert false : "should throw";
        } catch (IndexOutOfBoundsException e) {
            // expected
        }
        buf.free();
    }

    @Test
    public void sliceOff_exceedCapacity_throwsIOOBE() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(8, 8);
        try {
            buf.sliceOff(9);
            assert false : "should throw";
        } catch (IndexOutOfBoundsException e) {
            // expected
        }
        buf.free();
    }
}
