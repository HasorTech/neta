/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf;
import java.nio.BufferOverflowException;
import org.junit.jupiter.api.Test;

public class ByteBufIndexAndCompactionTest {
    @Test
    public void writeExactCapacity_succeeds() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(4, 4);
        buf.writeBytes(new byte[] { 1, 2, 3, 4 });
        assert buf.writerIndex() == 4;
        buf.free();
    }

    @Test
    public void writeExceedingCapacity_overflow() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(4, 4);
        buf.writeBytes(new byte[] { 1, 2, 3, 4 });

        try {
            buf.writeByte((byte) 5);
            assert false : "should throw BufferOverflowException";
        } catch (BufferOverflowException e) {
            // expected
        }
        buf.free();
    }

    @Test
    public void readBeyondWriteMark_throwsIOOBE() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        buf.writeBytes(new byte[] { 1, 2, 3 });
        // not marking writer -> markedWriterIndex = 0, readableBytes = 0

        try {
            buf.readByte();
            assert false : "should throw IndexOutOfBoundsException";
        } catch (IndexOutOfBoundsException e) {
            // expected: need markWriter before reading
        }
        buf.free();
    }

    @Test
    public void skipReadableBytes_advancesReader() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        buf.writeBytes(new byte[] { 1, 2, 3, 4, 5 });
        buf.markWriter();

        buf.skipReadableBytes(3);
        assert buf.readByte() == 4;
        assert buf.readByte() == 5;
        buf.free();
    }

    @Test
    public void skipWritableBytes_advancesWriter() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16, 16);
        buf.skipWritableBytes(5);
        assert buf.writerIndex() == 5;
        buf.free();
    }

    @Test
    public void skipReadableBytes_exceedingReadable_throwsIOOBE() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        buf.writeBytes(new byte[] { 1, 2 });
        buf.markWriter();

        try {
            buf.skipReadableBytes(3); // only 2 readable
            assert false : "should throw";
        } catch (IndexOutOfBoundsException e) {
            // expected
        }
        buf.free();
    }

    @Test
    public void markWriter_thenResetWriter() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        buf.writeBytes(new byte[] { 1, 2, 3 });
        buf.markWriter(); // markedWriterIndex = 3

        buf.writeBytes(new byte[] { 4, 5, 6 });
        assert buf.writerIndex() == 6;

        buf.resetWriter();
        assert buf.writerIndex() == 3;

        // new writes overwrite from position 3
        buf.writeBytes(new byte[] { 7, 8 });
        buf.markWriter();

        assert buf.readByte() == 1;
        assert buf.readByte() == 2;
        assert buf.readByte() == 3;
        assert buf.readByte() == 7;
        assert buf.readByte() == 8;
        buf.free();
    }

    @Test
    public void markReader_thenResetReader() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        buf.writeBytes(new byte[] { 1, 2, 3, 4, 5 });
        buf.markWriter();

        buf.readByte(); // 1
        buf.readByte(); // 2
        buf.markReader(); // marked at 2

        buf.readByte(); // 3
        buf.readByte(); // 4

        buf.resetReader();
        // should be back to markedReaderIndex (2)
        assert buf.readByte() == 3;
        buf.free();
    }

    @Test
    public void discardReadBytes_noReaderAdvance_isNoop() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16);
        buf.writeBytes(new byte[] { 1, 2, 3, 4 });
        buf.markWriter();

        // readerIndex is 0, discardReadBytes should be a no-op
        buf.discardReadBytes();
        assert buf.readerIndex() == 0;
        assert buf.readByte() == 1;
        buf.free();
    }

    @Test
    public void discardReadBytes_afterPartialRead() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16, 16);
        buf.writeBytes(new byte[] { 1, 2, 3, 4, 5 });
        buf.markWriter();

        buf.readByte(); // 1
        buf.readByte(); // 2

        buf.discardReadBytes();

        // After discard: data shifted, readerIndex reset to 0
        assert buf.readerIndex() == 0;
        assert buf.readByte() == 3;
        assert buf.readByte() == 4;
        assert buf.readByte() == 5;
        buf.free();
    }

    @Test
    public void discardReadBytes_whenAllRead() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16, 16);
        buf.writeBytes(new byte[] { 1, 2, 3 });
        buf.markWriter();

        buf.readByte(); // 1
        buf.readByte(); // 2
        buf.readByte(); // 3

        // readerIndex == writerIndex
        buf.discardReadBytes();
        assert buf.readerIndex() == 0;
        assert buf.writerIndex() == 0;
        buf.free();
    }

    @Test
    public void directBuffer_discardReadBytes() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.directBuffer(16, 16);
        buf.writeBytes(new byte[] { 1, 2, 3, 4, 5 });
        buf.markWriter();

        buf.readByte(); // 1
        buf.readByte(); // 2
        buf.discardReadBytes();

        assert buf.readerIndex() == 0;
        assert buf.readByte() == 3;
        assert buf.readByte() == 4;
        assert buf.readByte() == 5;
        buf.free();
    }
}
