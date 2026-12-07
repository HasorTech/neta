/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf.stream;
import java.io.IOException;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufInputStream;
import net.hasor.neta.bytebuf.ByteBufOutputStream;
import org.junit.jupiter.api.Test;

public class ByteBufOutputStreamTest extends ByteBufStreamTestSupport {
    @Test
    public void testOutputStream_write_single_byte() throws IOException {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        ByteBufOutputStream out = new ByteBufOutputStream(buf);

        out.write(0x41);
        out.write(0x42);
        out.flush();
        buf.markWriter();

        assert buf.readableBytes() == 2;
        assert buf.readByte() == 0x41;
        assert buf.readByte() == 0x42;
        buf.free();
    }

    @Test
    public void testOutputStream_write_array() throws IOException {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        ByteBufOutputStream out = new ByteBufOutputStream(buf);

        out.write(new byte[] { 10, 20, 30, 40 });
        out.flush();
        buf.markWriter();

        assert buf.readableBytes() == 4;
        assert buf.readByte() == 10;
        assert buf.readByte() == 20;
        assert buf.readByte() == 30;
        assert buf.readByte() == 40;
        buf.free();
    }

    @Test
    public void testOutputStream_write_array_with_offset() throws IOException {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        ByteBufOutputStream out = new ByteBufOutputStream(buf);

        out.write(new byte[] { 0, 0, 10, 20, 30, 0 }, 2, 3);
        out.flush();
        buf.markWriter();

        assert buf.readableBytes() == 3;
        assert buf.readByte() == 10;
        assert buf.readByte() == 20;
        assert buf.readByte() == 30;
        buf.free();
    }

    @Test
    public void testOutputStream_writeInt() throws IOException {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        ByteBufOutputStream out = new ByteBufOutputStream(buf);

        out.writeInt(0x01020304);
        out.flush();
        buf.markWriter();

        assert buf.readInt32() == 0x01020304;
        buf.free();
    }

    @Test
    public void testOutputStream_writeLong() throws IOException {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        ByteBufOutputStream out = new ByteBufOutputStream(buf);

        out.writeLong(Long.MIN_VALUE);
        out.flush();
        buf.markWriter();

        assert buf.readInt64() == Long.MIN_VALUE;
        buf.free();
    }

    @Test
    public void testOutputStream_writeShort() throws IOException {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        ByteBufOutputStream out = new ByteBufOutputStream(buf);

        out.writeShort(0x1234);
        out.flush();
        buf.markWriter();

        assert buf.readInt16() == 0x1234;
        buf.free();
    }

    @Test
    public void testOutputStream_writeFloat() throws IOException {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        ByteBufOutputStream out = new ByteBufOutputStream(buf);

        out.writeFloat(2.71f);
        out.flush();
        buf.markWriter();

        assert buf.readFloat32() == 2.71f;
        buf.free();
    }

    @Test
    public void testOutputStream_writeDouble() throws IOException {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        ByteBufOutputStream out = new ByteBufOutputStream(buf);

        out.writeDouble(Math.PI);
        out.flush();
        buf.markWriter();

        assert buf.readFloat64() == Math.PI;
        buf.free();
    }

    @Test
    public void testOutputStream_writeBoolean() throws IOException {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        ByteBufOutputStream out = new ByteBufOutputStream(buf);

        out.writeBoolean(true);
        out.writeBoolean(false);
        out.flush();
        buf.markWriter();

        assert buf.readByte() == 1 : "true should write 1";
        assert buf.readByte() == 0 : "false should write 0";
        buf.free();
    }

    @Test
    public void testOutputStream_writeChar() throws IOException {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        ByteBufOutputStream out = new ByteBufOutputStream(buf);

        out.writeChar('Z');
        out.flush();
        buf.markWriter();

        assert buf.readInt16() == 'Z';
        buf.free();
    }

    @Test
    public void testOutputStream_writeBytes() throws IOException {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(32);
        ByteBufOutputStream out = new ByteBufOutputStream(buf);

        out.writeBytes("ABC");
        out.flush();
        buf.markWriter();

        assert buf.readableBytes() == 3;
        assert buf.readByte() == 'A';
        assert buf.readByte() == 'B';
        assert buf.readByte() == 'C';
        buf.free();
    }

    @Test
    public void testOutputStream_writeChars() throws IOException {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(32);
        ByteBufOutputStream out = new ByteBufOutputStream(buf);

        out.writeChars("AB");
        out.flush();
        buf.markWriter();

        // writeChars writes 2 bytes per char
        assert buf.readableBytes() == 4;
        assert buf.readInt16() == 'A';
        assert buf.readInt16() == 'B';
        buf.free();
    }

    @Test
    public void testStream_roundTrip() throws IOException {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(128);
        ByteBufOutputStream out = new ByteBufOutputStream(buf);

        out.writeInt(42);
        out.writeShort(100);
        out.writeByte(7);
        out.writeFloat(1.5f);
        out.writeDouble(2.5);
        out.writeLong(999L);
        out.flush();
        buf.markWriter();

        ByteBufInputStream in = new ByteBufInputStream(buf);
        assert in.readInt() == 42;
        assert in.readShort() == 100;
        assert in.readByte() == 7;
        assert in.readFloat() == 1.5f;
        assert in.readDouble() == 2.5;
        assert in.readLong() == 999L;
        assert in.available() == 0;
        buf.free();
    }
}
