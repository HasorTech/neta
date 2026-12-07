/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf.lifecycle;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import org.junit.jupiter.api.Test;

public class ByteBufReleasedAccessTest {
    @Test
    public void readAfterFree_throwsISE() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        buf.writeBytes(new byte[] { 1, 2 });
        buf.markWriter();
        buf.free();

        try {
            buf.readByte();
            assert false : "should throw";
        } catch (IllegalStateException e) {
            // expected: "has been released."
        }
    }

    @Test
    public void writeAfterFree_throwsISE() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        buf.free();

        try {
            buf.writeByte((byte) 1);
            assert false : "should throw";
        } catch (IllegalStateException e) {
            // expected
        }
    }

    @Test
    public void isFree_afterRelease() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        assert !buf.isFree();
        assert buf.refCnt() == 1;

        buf.free();
        assert buf.isFree();
        assert buf.refCnt() == 0;
    }

    @Test
    public void doubleRelease_throwsISE() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        buf.free();

        try {
            buf.free();
            assert false : "double release should throw";
        } catch (IllegalStateException e) {
            // expected
        }
    }

    @Test
    public void asByteArray_afterFree_throwsISE() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        buf.writeBytes(new byte[] { 1 });
        buf.markWriter();
        buf.free();

        try {
            buf.asByteArray();
            assert false : "should throw";
        } catch (IllegalStateException e) {
            // expected
        }
    }

    @Test
    public void autoCloseable_freeOnClose() throws Exception {
        ByteBuf buf;
        try (ByteBuf b = ByteBufAllocator.DEFAULT.heapBuffer(16)) {
            b.writeBytes(new byte[] { 1, 2, 3 });
            b.markWriter();
            assert b.readByte() == 1;
            buf = b;
        }
        assert buf.isFree();
    }
}
