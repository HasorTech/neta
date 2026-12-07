/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf.composite;
import java.util.Arrays;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.bytebuf.CompositeByteBuf;
import org.junit.jupiter.api.Test;

public class CompositeByteBufViewTest extends CompositeByteBufTestSupport {
    @Test
    public void test_copy_returns_flat_buffer() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf1 = ByteBuf.wrap(new byte[] { 1, 2 });
        ByteBuf buf2 = ByteBuf.wrap(new byte[] { 3, 4 });

        try {
            composite.addComponent(buf1);
            composite.addComponent(buf2);

            ByteBuf copy = composite.copy();
            try {
                assert !(copy instanceof CompositeByteBuf) : "copy should be a flat buffer";
                assert copy.readableBytes() == 4;
                assert copy.readByte() == 1;
                assert copy.readByte() == 2;
                assert copy.readByte() == 3;
                assert copy.readByte() == 4;
            } finally {
                copy.free();
            }
        } finally {
            composite.free();
            freeIfOwned(buf1);
            freeIfOwned(buf2);
        }
    }

    @Test
    public void test_copy_after_partial_read() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf = ByteBuf.wrap(new byte[] { 1, 2, 3, 4, 5 });

        try {
            composite.addComponent(buf);
            composite.readByte(); // skip first byte
            composite.readByte(); // skip second byte

            ByteBuf copy = composite.copy();
            try {
                assert copy.readableBytes() == 3;
                assert copy.readByte() == 3;
                assert copy.readByte() == 4;
                assert copy.readByte() == 5;
            } finally {
                copy.free();
            }
        } finally {
            composite.free();
            freeIfOwned(buf);
        }
    }

    @Test
    public void test_copy_empty() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        try {
            ByteBuf copy = composite.copy();
            assert copy == ByteBuf.EMPTY;
        } finally {
            composite.free();
        }
    }

    @Test
    public void test_asByteArray() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf1 = ByteBuf.wrap(new byte[] { 10, 20 });
        ByteBuf buf2 = ByteBuf.wrap(new byte[] { 30, 40 });

        try {
            composite.addComponent(buf1);
            composite.addComponent(buf2);

            byte[] array = composite.asByteArray();
            assert Arrays.equals(array, new byte[] { 10, 20, 30, 40 });
        } finally {
            composite.free();
            freeIfOwned(buf1);
            freeIfOwned(buf2);
        }
    }

    @Test
    public void test_sliceOff_basic() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf = ByteBuf.wrap(new byte[] { 1, 2, 3, 4, 5 });

        try {
            composite.addComponent(buf);

            ByteBuf sliced = composite.sliceOff(3);
            try {
                assert sliced.readableBytes() == 3;
                assert sliced.readByte() == 1;
                assert sliced.readByte() == 2;
                assert sliced.readByte() == 3;

                // Remaining in composite
                assert composite.readableBytes() == 2;
                assert composite.readByte() == 4;
                assert composite.readByte() == 5;
            } finally {
                sliced.free();
            }
        } finally {
            composite.free();
            freeIfOwned(buf);
        }
    }

    @Test
    public void test_sliceOff_zero() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf = ByteBuf.wrap(new byte[] { 1, 2 });

        try {
            composite.addComponent(buf);
            ByteBuf sliced = composite.sliceOff(0);
            assert sliced == ByteBuf.EMPTY;
            assert composite.readableBytes() == 2;
        } finally {
            composite.free();
            freeIfOwned(buf);
        }
    }

    @Test
    public void test_asReadOnly() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf = ByteBuf.wrap(new byte[] { 1, 2, 3 });

        try {
            composite.addComponent(buf.retain()); // buf refCnt: 1 -> 2 via explicit shared retain

            ByteBuf readOnly = composite.asReadOnly();
            // ReadOnlyByteBuf delegates free() to composite,
            // so readOnly.free() == composite.free()
            assert readOnly != null;
            assert readOnly.readableBytes() == 3;
            assert readOnly.readByte() == 1;

            // free via readOnly (which frees composite internally)
            readOnly.free(); // composite refCnt: 1 -> 0, releases the shared retain, buf refCnt: 2 -> 1
        } finally {
            freeIfOwned(buf); // buf refCnt: 1 -> 0
        }
    }
}
