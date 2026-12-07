/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf.composite;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.bytebuf.CompositeByteBuf;
import org.junit.jupiter.api.Test;

public class CompositeByteBufReadTest extends CompositeByteBufTestSupport {
    @Test
    public void test_readByte_single_component() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf = ByteBuf.wrap(new byte[] { 10, 20, 30 });

        try {
            composite.addComponent(buf);
            assert composite.readByte() == 10;
            assert composite.readByte() == 20;
            assert composite.readByte() == 30;
            assert composite.readableBytes() == 0;
        } finally {
            composite.free();
            freeIfOwned(buf);
        }
    }

    @Test
    public void test_readByte_across_components() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf1 = ByteBuf.wrap(new byte[] { 1, 2 });
        ByteBuf buf2 = ByteBuf.wrap(new byte[] { 3, 4 });

        try {
            composite.addComponent(buf1);
            composite.addComponent(buf2);

            assert composite.readByte() == 1;
            assert composite.readByte() == 2;
            assert composite.readByte() == 3; // crosses component boundary
            assert composite.readByte() == 4;
        } finally {
            composite.free();
            freeIfOwned(buf1);
            freeIfOwned(buf2);
        }
    }

    @Test
    public void test_readBytes_within_component() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf = ByteBuf.wrap(new byte[] { 1, 2, 3, 4, 5 });

        try {
            composite.addComponent(buf);
            byte[] dst = new byte[3];
            composite.readBytes(dst);
            assert Arrays.equals(dst, new byte[] { 1, 2, 3 });
        } finally {
            composite.free();
            freeIfOwned(buf);
        }
    }

    @Test
    public void test_readBytes_spanning_components() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf1 = ByteBuf.wrap(new byte[] { 1, 2 });
        ByteBuf buf2 = ByteBuf.wrap(new byte[] { 3, 4, 5 });

        try {
            composite.addComponent(buf1);
            composite.addComponent(buf2);

            byte[] dst = new byte[4];
            composite.readBytes(dst);
            assert Arrays.equals(dst, new byte[] { 1, 2, 3, 4 });
        } finally {
            composite.free();
            freeIfOwned(buf1);
            freeIfOwned(buf2);
        }
    }

    @Test
    public void test_readBytes_spanning_three_components() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf1 = ByteBuf.wrap(new byte[] { 1 });
        ByteBuf buf2 = ByteBuf.wrap(new byte[] { 2 });
        ByteBuf buf3 = ByteBuf.wrap(new byte[] { 3 });

        try {
            composite.addComponent(buf1);
            composite.addComponent(buf2);
            composite.addComponent(buf3);

            byte[] dst = new byte[3];
            composite.readBytes(dst);
            assert Arrays.equals(dst, new byte[] { 1, 2, 3 });
        } finally {
            composite.free();
            freeIfOwned(buf1);
            freeIfOwned(buf2);
            freeIfOwned(buf3);
        }
    }

    @Test
    public void test_readInt16_spanning_components() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf1 = ByteBuf.wrap(new byte[] { 0x01 });
        ByteBuf buf2 = ByteBuf.wrap(new byte[] { 0x02 });

        try {
            composite.addComponent(buf1);
            composite.addComponent(buf2);

            short value = composite.readInt16();
            assert value == 0x0102 : "expected 0x0102, got " + value;
        } finally {
            composite.free();
            freeIfOwned(buf1);
            freeIfOwned(buf2);
        }
    }

    @Test
    public void test_readInt32_spanning_components() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf1 = ByteBuf.wrap(new byte[] { 0x00, 0x00 });
        ByteBuf buf2 = ByteBuf.wrap(new byte[] { 0x01, 0x00 });

        try {
            composite.addComponent(buf1);
            composite.addComponent(buf2);

            int value = composite.readInt32();
            assert value == 256 : "expected 256, got " + value;
        } finally {
            composite.free();
            freeIfOwned(buf1);
            freeIfOwned(buf2);
        }
    }

    @Test
    public void test_readInt64_spanning_components() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf1 = ByteBuf.wrap(new byte[] { 0, 0, 0, 0 });
        ByteBuf buf2 = ByteBuf.wrap(new byte[] { 0, 0, 0, 1 });

        try {
            composite.addComponent(buf1);
            composite.addComponent(buf2);

            long value = composite.readInt64();
            assert value == 1L : "expected 1, got " + value;
        } finally {
            composite.free();
            freeIfOwned(buf1);
            freeIfOwned(buf2);
        }
    }

    @Test
    public void test_getByte_single_component() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf = ByteBuf.wrap(new byte[] { 10, 20, 30 });

        try {
            composite.addComponent(buf);
            assert composite.getByte(0) == 10;
            assert composite.getByte(1) == 20;
            assert composite.getByte(2) == 30;
            // readerIndex should not change
            assert composite.readableBytes() == 3;
        } finally {
            composite.free();
            freeIfOwned(buf);
        }
    }

    @Test
    public void test_getByte_across_components() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf1 = ByteBuf.wrap(new byte[] { 'A', 'B' });
        ByteBuf buf2 = ByteBuf.wrap(new byte[] { 'C', 'D' });

        try {
            composite.addComponent(buf1);
            composite.addComponent(buf2);

            assert composite.getByte(0) == 'A';
            assert composite.getByte(1) == 'B';
            assert composite.getByte(2) == 'C';
            assert composite.getByte(3) == 'D';
        } finally {
            composite.free();
            freeIfOwned(buf1);
            freeIfOwned(buf2);
        }
    }

    @Test
    public void test_getBytes_spanning_components() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf1 = ByteBuf.wrap(new byte[] { 1, 2, 3 });
        ByteBuf buf2 = ByteBuf.wrap(new byte[] { 4, 5, 6 });

        try {
            composite.addComponent(buf1);
            composite.addComponent(buf2);

            byte[] dst = new byte[4];
            composite.getBytes(1, dst);
            assert Arrays.equals(dst, new byte[] { 2, 3, 4, 5 });
        } finally {
            composite.free();
            freeIfOwned(buf1);
            freeIfOwned(buf2);
        }
    }

    @Test
    public void test_getInt32_at_boundary() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        // int value 0x01020304 split across two components
        ByteBuf buf1 = ByteBuf.wrap(new byte[] { 0x01 });
        ByteBuf buf2 = ByteBuf.wrap(new byte[] { 0x02, 0x03, 0x04 });

        try {
            composite.addComponent(buf1);
            composite.addComponent(buf2);

            int value = composite.getInt32(0);
            assert value == 0x01020304 : "expected 0x01020304, got " + Integer.toHexString(value);
        } finally {
            composite.free();
            freeIfOwned(buf1);
            freeIfOwned(buf2);
        }
    }

    @Test
    public void test_readBuffer_ByteBuffer() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf1 = ByteBuf.wrap(new byte[] { 1, 2 });
        ByteBuf buf2 = ByteBuf.wrap(new byte[] { 3, 4 });

        try {
            composite.addComponent(buf1);
            composite.addComponent(buf2);

            ByteBuffer dst = ByteBuffer.allocate(4);
            int read = composite.readBuffer(dst);
            assert read == 4;
            dst.flip();
            assert dst.get() == 1;
            assert dst.get() == 2;
            assert dst.get() == 3;
            assert dst.get() == 4;
        } finally {
            composite.free();
            freeIfOwned(buf1);
            freeIfOwned(buf2);
        }
    }

    @Test
    public void test_readBuffer_ByteBuf() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf1 = ByteBuf.wrap(new byte[] { 10, 20 });
        ByteBuf buf2 = ByteBuf.wrap(new byte[] { 30, 40 });

        try {
            composite.addComponent(buf1);
            composite.addComponent(buf2);

            ByteBuf dst = ByteBufUtils.UNPOOLED_HEAP_ALLOCATOR.buffer(10, 10);
            try {
                int read = composite.readBuffer(dst, 4);
                dst.markWriter();
                assert read == 4;
                assert dst.readByte() == 10;
                assert dst.readByte() == 20;
                assert dst.readByte() == 30;
                assert dst.readByte() == 40;
            } finally {
                dst.free();
            }
        } finally {
            composite.free();
            freeIfOwned(buf1);
            freeIfOwned(buf2);
        }
    }

    @Test
    public void test_readString_spanning_components() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf1 = ByteBuf.wrap("Hel".getBytes(StandardCharsets.US_ASCII));
        ByteBuf buf2 = ByteBuf.wrap("lo!".getBytes(StandardCharsets.US_ASCII));

        try {
            composite.addComponent(buf1);
            composite.addComponent(buf2);

            String str = composite.readString(6, StandardCharsets.US_ASCII);
            assert StringUtils.equals("Hello!", str) : "expected 'Hello!', got '" + str + "'";
        } finally {
            composite.free();
            freeIfOwned(buf1);
            freeIfOwned(buf2);
        }
    }

    @Test
    public void test_expectLine_spanning_components() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf1 = ByteBuf.wrap("Hello".getBytes(StandardCharsets.US_ASCII));
        ByteBuf buf2 = ByteBuf.wrap("\r\n".getBytes(StandardCharsets.US_ASCII));

        try {
            composite.addComponent(buf1);
            composite.addComponent(buf2);

            assert composite.hasLine();
            String line = composite.readLine(StandardCharsets.US_ASCII);
            assert StringUtils.equals("Hello", line) : "expected 'Hello', got '" + line + "'";
        } finally {
            composite.free();
            freeIfOwned(buf1);
            freeIfOwned(buf2);
        }
    }

    @Test
    public void test_readUInt8() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf = ByteBuf.wrap(new byte[] { (byte) 0xFF });

        try {
            composite.addComponent(buf);
            short value = composite.readUInt8();
            assert value == 255 : "expected 255, got " + value;
        } finally {
            composite.free();
            freeIfOwned(buf);
        }
    }

    @Test
    public void test_readUInt16_spanning() {
        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf1 = ByteBuf.wrap(new byte[] { (byte) 0xFF });
        ByteBuf buf2 = ByteBuf.wrap(new byte[] { (byte) 0xFF });

        try {
            composite.addComponent(buf1);
            composite.addComponent(buf2);
            int value = composite.readUInt16();
            assert value == 65535 : "expected 65535, got " + value;
        } finally {
            composite.free();
            freeIfOwned(buf1);
            freeIfOwned(buf2);
        }
    }

    @Test
    public void test_readFloat32_spanning() {
        int intBits = Float.floatToRawIntBits(3.14f);
        byte[] bytes = new byte[4];
        bytes[0] = (byte) (intBits >>> 24);
        bytes[1] = (byte) (intBits >>> 16);
        bytes[2] = (byte) (intBits >>> 8);
        bytes[3] = (byte) intBits;

        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf1 = ByteBuf.wrap(new byte[] { bytes[0], bytes[1] });
        ByteBuf buf2 = ByteBuf.wrap(new byte[] { bytes[2], bytes[3] });

        try {
            composite.addComponent(buf1);
            composite.addComponent(buf2);

            float value = composite.readFloat32();
            assert Math.abs(value - 3.14f) < 0.001f : "expected ~3.14, got " + value;
        } finally {
            composite.free();
            freeIfOwned(buf1);
            freeIfOwned(buf2);
        }
    }

    @Test
    public void test_readFloat64_spanning() {
        long longBits = Double.doubleToRawLongBits(2.718281828);
        byte[] bytes = new byte[8];

        for (int i = 0; i < 8; i++) {
            bytes[i] = (byte) (longBits >>> (56 - i * 8));
        }

        CompositeByteBuf composite = ByteBufUtils.compositeBuffer();
        ByteBuf buf1 = ByteBuf.wrap(new byte[] { bytes[0], bytes[1], bytes[2] });
        ByteBuf buf2 = ByteBuf.wrap(new byte[] { bytes[3], bytes[4], bytes[5], bytes[6], bytes[7] });

        try {
            composite.addComponent(buf1);
            composite.addComponent(buf2);

            double value = composite.readFloat64();
            assert Math.abs(value - 2.718281828) < 0.000001 : "expected ~2.718281828, got " + value;
        } finally {
            composite.free();
            freeIfOwned(buf1);
            freeIfOwned(buf2);
        }
    }
}
