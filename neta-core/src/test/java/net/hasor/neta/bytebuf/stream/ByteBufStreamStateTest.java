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
import net.hasor.neta.bytebuf.ByteBufOutputStream;
import org.junit.jupiter.api.Test;

public class ByteBufStreamStateTest extends ByteBufStreamBoundaryTestSupport {
    @Test
    public void testIsOpen_newBuffer() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(64);
        assert buf.isOpen() : "new buffer should be open";
        buf.release();
    }

    @Test
    public void testIsOpen_afterRelease() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(64);
        buf.release();
        assert !buf.isOpen() : "released buffer should not be open";
    }

    @Test
    public void testIsOpen_directBuffer() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.directBuffer(64);
        assert buf.isOpen();
        buf.release();
        assert !buf.isOpen();
    }

    @Test
    public void testIsOpen_wrapBuffer() {
        ByteBuf buf = ByteBuf.wrap(new byte[16], true);
        assert buf.isOpen();
        buf.release();
        assert !buf.isOpen();
    }

    @Test
    public void testWrittenBytes_basic() throws IOException {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(256);
        ByteBufOutputStream out = new ByteBufOutputStream(buf);

        out.write(1);
        out.write(2);
        out.write(3);

        // writtenBytes = writerIndex - markedWriterIndex (bytes since last markWriter)
        assert out.writtenBytes() == 3 : "expected 3, got " + out.writtenBytes();

        // after markWriter, writtenBytes resets to 0
        buf.markWriter();
        assert out.writtenBytes() == 0 : "expected 0 after markWriter, got " + out.writtenBytes();
        buf.release();
    }

    @Test
    public void testWrittenBytes_afterMultipleWrites() throws IOException {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(256);
        ByteBufOutputStream out = new ByteBufOutputStream(buf);

        out.write(new byte[] { 1, 2, 3, 4, 5 });
        assert out.writtenBytes() == 5;

        out.writeInt(42);
        assert out.writtenBytes() == 9 : "expected 9, got " + out.writtenBytes();

        // markWriter resets the counter
        buf.markWriter();
        assert out.writtenBytes() == 0;
        buf.release();
    }

    @Test
    public void testWrittenBytes_differentFromWritableBytes() throws IOException {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(100, 100);
        ByteBufOutputStream out = new ByteBufOutputStream(buf);

        out.write(new byte[10]);

        // writtenBytes should be 10 (bytes written since last mark)
        // writableBytes should be capacity - 10
        assert out.writtenBytes() == 10;
        assert buf.writableBytes() == buf.capacity() - 10;
        assert out.writtenBytes() != buf.writableBytes();
        buf.release();
    }

    @Test
    public void testAutoFlush_enabled() throws IOException {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(256);
        ByteBufOutputStream out = new ByteBufOutputStream(buf, 0); // cacheSize=0 means flush on every write

        out.write(42);
        // autoFlush should mark writer automatically, making data readable
        assert buf.readableBytes() == 1 : "autoFlush should make data readable immediately";
        assert buf.readByte() == 42;
        buf.release();
    }

    @Test
    public void testAutoFlush_disabled() throws IOException {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(256);
        ByteBufOutputStream out = new ByteBufOutputStream(buf); // default cacheSize=-1, no auto-flush

        out.write(42);
        // without autoFlush, data should NOT be readable until markWriter is called
        assert buf.readableBytes() == 0 : "without autoFlush, data should not be readable";
        buf.markWriter();
        assert buf.readableBytes() == 1;
        buf.release();
    }
}
