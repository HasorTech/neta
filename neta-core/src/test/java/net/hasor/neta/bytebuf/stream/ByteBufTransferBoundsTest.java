/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf.stream;
import java.nio.ByteBuffer;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import org.junit.jupiter.api.Test;

public class ByteBufTransferBoundsTest {
    @Test
    public void writeZeroBytes_isNoop() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        int written = buf.writeBytes(new byte[0]);
        assert written == 0;
        assert buf.writerIndex() == 0;
        buf.free();
    }

    @Test
    public void readZeroBytes_isNoop() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        buf.writeBytes(new byte[] { 1, 2, 3 });
        buf.markWriter();

        int read = buf.readBytes(new byte[0]);
        assert read == 0;
        assert buf.readerIndex() == 0;
        buf.free();
    }

    @Test
    public void writeBuffer_zeroLength_isNoop() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        ByteBuffer src = ByteBuffer.allocate(0);

        int written = buf.writeBuffer(src, 0);
        assert written == 0;
        buf.free();
    }

    @Test
    public void setBuffer_and_getBuffer_withByteBuffer() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(32);
        buf.writeBytes(new byte[16]);

        ByteBuffer src = ByteBuffer.wrap(new byte[] { 11, 22, 33, 44 });
        buf.setBuffer(0, src, 4);
        buf.markWriter();

        ByteBuffer dst = ByteBuffer.allocate(4);
        buf.getBuffer(0, dst, 4);
        dst.flip();

        assert dst.get() == 11;
        assert dst.get() == 22;
        assert dst.get() == 33;
        assert dst.get() == 44;
        buf.free();
    }

    @Test
    public void setBuffer_and_getBuffer_withByteBuf() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(32);
        buf.writeBytes(new byte[16]);

        ByteBuf src = ByteBuf.wrap(new byte[] { 55, 66, 77, 88 });
        buf.setBuffer(0, src, 4);
        buf.markWriter();

        ByteBuf dst = ByteBufAllocator.DEFAULT.heapBuffer(16);
        buf.getBuffer(0, dst, 4);
        dst.markWriter();

        assert dst.readByte() == 55;
        assert dst.readByte() == 66;
        assert dst.readByte() == 77;
        assert dst.readByte() == 88;

        src.free();
        dst.free();
        buf.free();
    }

    @Test
    public void writeBytes_withOffset() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        byte[] data = { 10, 20, 30, 40, 50 };
        buf.writeBytes(data, 2, 3); // write [30, 40, 50]
        buf.markWriter();

        assert buf.readByte() == 30;
        assert buf.readByte() == 40;
        assert buf.readByte() == 50;
        buf.free();
    }

    @Test
    public void readBytes_withOffset() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        buf.writeBytes(new byte[] { 1, 2, 3, 4, 5 });
        buf.markWriter();

        byte[] dst = new byte[7];
        int read = buf.readBytes(dst, 2, 3); // read 3 bytes into dst starting at offset 2
        assert read == 3;
        assert dst[0] == 0; // untouched
        assert dst[1] == 0;
        assert dst[2] == 1;
        assert dst[3] == 2;
        assert dst[4] == 3;
        buf.free();
    }
}
