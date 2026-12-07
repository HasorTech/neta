/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf.primitive;
import java.nio.ByteBuffer;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import org.junit.jupiter.api.Test;

public class ByteBufAbsoluteWriteBoundsTest {
    @Test
    public void bug1_setByte_atLargeOffset_throwsOOB_heap() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16, 16);
        try {
            // Buffer has 16 writable bytes. Setting at offset 20 should fail.
            buf.setByte(20, (byte) 0x42);
            assert false : "expected IndexOutOfBoundsException for offset beyond writable area";
        } catch (IndexOutOfBoundsException e) {
            // expected
        } finally {
            buf.free();
        }
    }

    @Test
    public void bug1_setByte_atLargeOffset_throwsOOB_direct() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.directBuffer(16, 16);
        try {
            buf.setByte(20, (byte) 0x42);
            assert false : "expected IndexOutOfBoundsException for offset beyond writable area";
        } catch (IndexOutOfBoundsException e) {
            // expected
        } finally {
            buf.free();
        }
    }

    @Test
    public void bug1_setByte_atLargeOffset_throwsOOB_pooled() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.pooledBuffer(16, 16);
        try {
            buf.setByte(20, (byte) 0x42);
            assert false : "expected IndexOutOfBoundsException for offset beyond writable area";
        } catch (IndexOutOfBoundsException e) {
            // expected
        } finally {
            buf.free();
        }
    }

    @Test
    public void bug1_setByte_atExactBoundary_succeeds() {
        // offset=15, writableBytes=1 → 15+1=16 == maxCapacity → should succeed
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16, 16);
        try {
            buf.setByte(15, (byte) 0x42);
            // Should not throw — exact boundary is valid
        } finally {
            buf.free();
        }
    }

    @Test
    public void bug1_setByte_pastExactBoundary_throwsOOB() {
        // offset=16, writableBytes=1 → 16+1=17 > 16 → should fail
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16, 16);
        try {
            buf.setByte(16, (byte) 0x42);
            assert false : "expected IndexOutOfBoundsException at offset=maxCapacity";
        } catch (IndexOutOfBoundsException e) {
            // expected
        } finally {
            buf.free();
        }
    }

    @Test
    public void bug1_setInt32_atLargeOffset_throwsOOB() {
        // setInt32 needs 4 bytes. offset=14, needs 14+4=18 > 16 → should fail
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16, 16);
        try {
            buf.setInt32(14, 0x12345678);
            assert false : "expected IndexOutOfBoundsException for setInt32 beyond boundary";
        } catch (IndexOutOfBoundsException e) {
            // expected
        } finally {
            buf.free();
        }
    }

    @Test
    public void bug1_setInt32_atExactBoundary_succeeds() {
        // setInt32 needs 4 bytes. offset=12, needs 12+4=16 == maxCapacity → should succeed
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16, 16);
        try {
            buf.setInt32(12, 0x12345678);
            // Should not throw — exact boundary is valid
        } finally {
            buf.free();
        }
    }

    @Test
    public void bug1_setBytes_atLargeOffset_throwsOOB() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16, 16);
        byte[] data = new byte[] { 1, 2, 3, 4 };

        try {
            // offset=14, len=4 → 14+4=18 > 16 → should fail
            buf.setBytes(14, data);
            assert false : "expected IndexOutOfBoundsException for setBytes beyond boundary";
        } catch (IndexOutOfBoundsException e) {
            // expected
        } finally {
            buf.free();
        }
    }

    @Test
    public void bug1_setBytes_withinBounds_succeeds() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16, 16);
        byte[] data = new byte[] { 1, 2, 3, 4 };

        try {
            // offset=12, len=4 → 12+4=16 == maxCapacity → should succeed
            buf.setBytes(12, data);
        } finally {
            buf.free();
        }
    }

    @Test
    public void bug1_offsetAfterPartialWrite_heap() {
        // Write 10 bytes, markWriter. Now writable area starts at writerIndex=10.
        // set at offset=7 with 1 byte → 10+7=17 > 16 → should fail for fixed-size buf
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16, 16);
        try {
            buf.writeBytes(new byte[10]);
            buf.markWriter();
            // After markWriter, markedWriterIndex=10. writableBytes = 16 - (10-0) = 6.
            // offset=6 needs 6+1=7 > 6? No, writable is maxCapacity - (markedWriterIndex - markedReaderIndex) = 16 - 10 = 6
            // So offset=6 + 1 byte = 7 > 6 → should fail
            buf.setByte(6, (byte) 0x42);
            assert false : "expected IndexOutOfBoundsException";
        } catch (IndexOutOfBoundsException e) {
            // expected
        } finally {
            buf.free();
        }
    }

    @Test
    public void bug1_offsetAfterPartialWrite_withinBounds() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16, 16);
        try {
            buf.writeBytes(new byte[10]);
            buf.markWriter();
            // writable = 6, offset=5 + 1 byte = 6 == 6 → should succeed
            buf.setByte(5, (byte) 0x42);
        } finally {
            buf.free();
        }
    }

    @Test
    public void bug1_setBuffer_ByteBuffer_atLargeOffset_throwsOOB() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16, 16);
        ByteBuffer src = ByteBuffer.wrap(new byte[] { 1, 2, 3, 4 });

        try {
            buf.setBuffer(14, src);
            assert false : "expected IndexOutOfBoundsException";
        } catch (IndexOutOfBoundsException e) {
            // expected
        } finally {
            buf.free();
        }
    }

    @Test
    public void bug1_setBuffer_ByteBuf_atLargeOffset_throwsOOB() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(16, 16);
        ByteBuf src = ByteBuf.wrap(new byte[] { 1, 2, 3, 4 });

        try {
            buf.setBuffer(14, src);
            assert false : "expected IndexOutOfBoundsException";
        } catch (IndexOutOfBoundsException e) {
            // expected
        } finally {
            src.free();
            buf.free();
        }
    }

    @Test
    public void bug1_wrapBuffer_setByte_atLargeOffset_throwsOOB() {
        ByteBuf buf = ByteBuf.wrap(new byte[16], false);
        try {
            buf.setByte(20, (byte) 0x42);
            assert false : "expected IndexOutOfBoundsException for wrap buffer";
        } catch (IndexOutOfBoundsException e) {
            // expected — offsetWritable catches the invalid offset
        } finally {
            buf.free();
        }
    }

    @Test
    public void bug1_wrapBuffer_setInt64_atLargeOffset_throwsOOB() {
        ByteBuf buf = ByteBuf.wrap(new byte[16], false);
        try {
            // setInt64 needs 8 bytes. offset=12 → 12+8=20 > 16 → fail
            buf.setInt64(12, 0x123456789ABCDEF0L);
            assert false : "expected IndexOutOfBoundsException";
        } catch (IndexOutOfBoundsException e) {
            // expected
        } finally {
            buf.free();
        }
    }

    @Test
    public void bug1_wrapBuffer_setFloat64_atLargeOffset_throwsOOB() {
        ByteBuf buf = ByteBuf.wrap(new byte[16], false);
        try {
            buf.setFloat64(12, 3.14);
            assert false : "expected IndexOutOfBoundsException";
        } catch (IndexOutOfBoundsException e) {
            // expected
        } finally {
            buf.free();
        }
    }

    @Test
    public void bug1_wrapBuffer_setString_atLargeOffset_throwsOOB() {
        ByteBuf buf = ByteBuf.wrap(new byte[16], false);
        try {
            buf.setString(14, "hello", java.nio.charset.StandardCharsets.UTF_8);
            assert false : "expected IndexOutOfBoundsException";
        } catch (IndexOutOfBoundsException e) {
            // expected
        } finally {
            buf.free();
        }
    }

    @Test
    public void bug1_ringHeap_setByte_atLargeOffset_throwsOOB() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.ringHeapBuffer(16);
        try {
            buf.setByte(20, (byte) 0x42);
            assert false : "expected IndexOutOfBoundsException for ring buffer";
        } catch (IndexOutOfBoundsException e) {
            // expected
        } finally {
            buf.free();
        }
    }

    @Test
    public void bug1_ringDirect_setByte_atLargeOffset_throwsOOB() {
        ByteBuf buf = ByteBufAllocator.DEFAULT.ringDirectBuffer(16);
        try {
            buf.setByte(20, (byte) 0x42);
            assert false : "expected IndexOutOfBoundsException for ring direct buffer";
        } catch (IndexOutOfBoundsException e) {
            // expected
        } finally {
            buf.free();
        }
    }
}
