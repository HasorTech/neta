/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf.primitive;
import java.nio.ByteOrder;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.bytebuf.CompositeByteBuf;
import org.junit.jupiter.api.Test;

public class ByteBufCopyByteOrderTest {
    @Test
    public void copy_preserves_littleEndian_heap() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        buf.order(ByteOrder.LITTLE_ENDIAN);
        buf.writeInt32(0x01020304);
        buf.markWriter();

        ByteBuf copy = buf.copy();
        try {
            assert copy.order() == ByteOrder.LITTLE_ENDIAN : "copy should preserve LITTLE_ENDIAN, got " + copy.order();
            assert copy.readInt32() == 0x01020304 : "copy should read same value with same byte order";
        } finally {
            copy.free();
            buf.free();
        }
    }

    @Test
    public void copy_preserves_littleEndian_direct() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.directBuffer(16);
        buf.order(ByteOrder.LITTLE_ENDIAN);
        buf.writeInt32(0x01020304);
        buf.markWriter();

        ByteBuf copy = buf.copy();
        try {
            assert copy.order() == ByteOrder.LITTLE_ENDIAN : "copy should preserve LITTLE_ENDIAN, got " + copy.order();
            assert copy.readInt32() == 0x01020304 : "copy should read same value with same byte order";
        } finally {
            copy.free();
            buf.free();
        }
    }

    @Test
    public void copy_preserves_littleEndian_pooled() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.pooledBuffer(16);
        buf.order(ByteOrder.LITTLE_ENDIAN);
        buf.writeInt32(0x01020304);
        buf.markWriter();

        ByteBuf copy = buf.copy();
        try {
            assert copy.order() == ByteOrder.LITTLE_ENDIAN : "copy should preserve LITTLE_ENDIAN, got " + copy.order();
            assert copy.readInt32() == 0x01020304;
        } finally {
            copy.free();
            buf.free();
        }
    }

    @Test
    public void copy_preserves_littleEndian_wrapArray() {
        ByteBuf buf = ByteBuf.wrap(new byte[16], true);
        buf.order(ByteOrder.LITTLE_ENDIAN);
        buf.writeInt32(0x01020304);
        buf.markWriter();

        ByteBuf copy = buf.copy();
        try {
            assert copy.order() == ByteOrder.LITTLE_ENDIAN : "copy should preserve LITTLE_ENDIAN, got " + copy.order();
            assert copy.readInt32() == 0x01020304;
        } finally {
            copy.free();
            buf.free();
        }
    }

    @Test
    public void copy_preserves_littleEndian_wrapByteBuffer() {
        ByteBuf buf = ByteBuf.wrap(java.nio.ByteBuffer.allocate(16), true);
        buf.order(ByteOrder.LITTLE_ENDIAN);
        buf.writeInt32(0x01020304);
        buf.markWriter();

        ByteBuf copy = buf.copy();
        try {
            assert copy.order() == ByteOrder.LITTLE_ENDIAN : "copy should preserve LITTLE_ENDIAN, got " + copy.order();
            assert copy.readInt32() == 0x01020304;
        } finally {
            copy.free();
            buf.free();
        }
    }

    @Test
    public void copy_preserves_littleEndian_ringHeap() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.ringHeapBuffer(64);
        buf.order(ByteOrder.LITTLE_ENDIAN);
        buf.writeInt32(0x01020304);
        buf.markWriter();

        ByteBuf copy = buf.copy();
        try {
            assert copy.order() == ByteOrder.LITTLE_ENDIAN : "copy should preserve LITTLE_ENDIAN, got " + copy.order();
            assert copy.readInt32() == 0x01020304;
        } finally {
            copy.free();
            buf.free();
        }
    }

    @Test
    public void copy_preserves_littleEndian_ringDirect() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.ringDirectBuffer(64);
        buf.order(ByteOrder.LITTLE_ENDIAN);
        buf.writeInt32(0x01020304);
        buf.markWriter();

        ByteBuf copy = buf.copy();
        try {
            assert copy.order() == ByteOrder.LITTLE_ENDIAN : "copy should preserve LITTLE_ENDIAN, got " + copy.order();
            assert copy.readInt32() == 0x01020304;
        } finally {
            copy.free();
            buf.free();
        }
    }

    @Test
    public void copy_preserves_littleEndian_composite() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf part = ByteBufAllocator.DEFAULT.heapBuffer(16);
        part.order(ByteOrder.LITTLE_ENDIAN);
        part.writeInt32(0x01020304);
        part.markWriter();
        composite.addComponent(part);
        composite.order(ByteOrder.LITTLE_ENDIAN);

        ByteBuf copy = composite.copy();
        try {
            assert copy.order() == ByteOrder.LITTLE_ENDIAN : "composite copy should preserve LITTLE_ENDIAN, got " + copy.order();
        } finally {
            copy.free();
            composite.free();
        }
    }

    @Test
    public void copy_preserves_bigEndian_default() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        // default is BIG_ENDIAN, don't change it
        buf.writeInt32(0x01020304);
        buf.markWriter();

        ByteBuf copy = buf.copy();
        try {
            assert copy.order() == ByteOrder.BIG_ENDIAN : "copy should default to BIG_ENDIAN, got " + copy.order();
            assert copy.readInt32() == 0x01020304;
        } finally {
            copy.free();
            buf.free();
        }
    }

    @Test
    public void copy_littleEndian_data_integrity() {
        // Write in LITTLE_ENDIAN, copy, read back — values must match
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(32);
        buf.order(ByteOrder.LITTLE_ENDIAN);
        buf.writeInt16((short) 0x0102);
        buf.writeInt32(0x03040506);
        buf.writeInt64(0x0708091011121314L);
        buf.markWriter();

        ByteBuf copy = buf.copy();
        try {
            assert copy.order() == ByteOrder.LITTLE_ENDIAN;
            assert copy.readInt16() == (short) 0x0102;
            assert copy.readInt32() == 0x03040506;
            assert copy.readInt64() == 0x0708091011121314L;
        } finally {
            copy.free();
            buf.free();
        }
    }
}
