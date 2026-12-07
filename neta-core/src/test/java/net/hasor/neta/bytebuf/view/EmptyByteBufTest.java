/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.bytebuf.view;
import java.nio.BufferOverflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.ReadOnlyBufferException;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import static org.junit.jupiter.api.Assertions.*;

public class EmptyByteBufTest {
    @Test
    public void sharedEmptyNeverAcquiresStorageOrChangesIndexes() throws Exception {
        ByteBuf empty = ByteBuf.EMPTY;
        assertNull(empty.alloc());
        assertFalse(empty.isDirect());
        assertSame(empty, empty.retain());
        assertSame(empty, empty.retain(17));
        assertFalse(empty.release());
        assertFalse(empty.release(17));
        empty.free();
        empty.close();
        empty.clear();
        empty.discardReadBytes();

        assertSame(empty, empty.markReader());
        assertSame(empty, empty.markWriter());
        assertSame(empty, empty.resetReader());
        assertSame(empty, empty.resetWriter());
        assertSame(empty, empty.flush());
        assertSame(empty, empty.asReadOnly());
        assertSame(empty, empty.slice(0, 0));
        assertSame(empty, empty.copy(0, 0));
        assertSame(empty, empty.sliceOff(0));
        assertSame(empty, empty.skipReadableBytes(0));
        assertSame(empty, empty.skipWritableBytes(0));
        assertArrayEquals(new byte[0], empty.asByteArray());
        assertEquals(1, empty.refCnt());
        assertFalse(empty.isFree());
        assertTrue(empty.isOpen());
        assertZeroIndexes(empty);
    }

    @Test
    public void primitiveOperationsCannotReadOrWriteStorage() {
        ByteBuf empty = ByteBuf.EMPTY;

        assertPrimitiveFailures(IndexOutOfBoundsException.class, empty::readByte, empty::readInt16, empty::readInt24, empty::readInt32, empty::readInt64, empty::readFloat32, empty::readFloat64, empty::readUInt8, empty::readUInt16, empty::readUInt24, empty::readUInt32);
        assertPrimitiveFailures(IndexOutOfBoundsException.class, () -> empty.getByte(0), () -> empty.getInt16(0), () -> empty.getInt24(0), () -> empty.getInt32(0), () -> empty.getInt64(0), () -> empty.getFloat32(0), () -> empty.getFloat64(0), () -> empty.getUInt8(0), () -> empty.getUInt16(0), () -> empty.getUInt24(0), () -> empty.getUInt32(0));
        assertPrimitiveFailures(IndexOutOfBoundsException.class, () -> empty.setByte(0, (byte) 0), () -> empty.setInt16(0, (short) 0), () -> empty.setInt24(0, 0), () -> empty.setInt32(0, 0), () -> empty.setInt64(0, 0L), () -> empty.setFloat32(0, 0F), () -> empty.setFloat64(0, 0D));
        assertPrimitiveFailures(BufferOverflowException.class, () -> empty.writeByte((byte) 0), () -> empty.writeInt16((short) 0), () -> empty.writeInt24(0), () -> empty.writeInt32(0), () -> empty.writeUInt32(0L), () -> empty.writeInt64(0L), () -> empty.writeFloat32(0F), () -> empty.writeFloat64(0D));
    }

    @Test
    public void arrayTransfersCopyZeroBytesWithoutChangingThePeer() {
        ByteBuf empty = ByteBuf.EMPTY;
        byte[] data = { 17, 23 };
        assertEquals(0, empty.readBytes(data, 1, 8));
        assertEquals(0, empty.writeBytes(data, 1, 8));
        assertEquals(0, empty.getBytes(0, data, data.length, 0));
        empty.setBytes(0, data, data.length, 0);
        empty.setBytes(0, new byte[0]);

        assertArrayEquals(new byte[] { 17, 23 }, data);
        assertThrows(IndexOutOfBoundsException.class, () -> empty.getBytes(0, data, 0, 1));
        assertThrows(IndexOutOfBoundsException.class, () -> empty.setBytes(0, data, 0, 1));
        assertThrows(IndexOutOfBoundsException.class, () -> empty.readBytes(data, 3, 0));
        assertThrows(IndexOutOfBoundsException.class, () -> empty.writeBytes(data, 3, 0));
        assertThrows(NullPointerException.class, () -> empty.readBytes(null, 0, 0));
        assertThrows(NullPointerException.class, () -> empty.writeBytes(null, 0, 0));
    }

    @Test
    public void nioTransfersPreservePositionsAndReadOnlyRules() {
        for (ByteBuffer peer : new ByteBuffer[] { ByteBuffer.allocate(4), ByteBuffer.allocateDirect(4) }) {
            peer.position(1).limit(3);
            assertEquals(0, ByteBuf.EMPTY.read(peer));
            assertEquals(0, ByteBuf.EMPTY.write(peer));
            assertEquals(0, ByteBuf.EMPTY.readBuffer(peer, 9));
            assertEquals(0, ByteBuf.EMPTY.writeBuffer(peer, 9));
            assertEquals(0, ByteBuf.EMPTY.getBuffer(0, peer, 0));
            assertEquals(0, ByteBuf.EMPTY.setBuffer(0, peer, 0));
            assertEquals(1, peer.position());
            assertEquals(3, peer.limit());
            ByteBuffer readOnly = peer.asReadOnlyBuffer();
            assertEquals(0, ByteBuf.EMPTY.writeBuffer(readOnly, 1));
            assertThrows(ReadOnlyBufferException.class, () -> ByteBuf.EMPTY.readBuffer(readOnly, 0));
            assertThrows(IndexOutOfBoundsException.class, () -> ByteBuf.EMPTY.getBuffer(0, peer, 1));
            assertThrows(IndexOutOfBoundsException.class, () -> ByteBuf.EMPTY.setBuffer(0, peer, 1));
        }
    }

    @Test
    public void bufferTransfersPreservePeerIndexesAndOwnership() {
        ByteBuf peer = ByteBuf.wrap(new byte[] { 3, 5 });
        try {
            assertEquals(0, ByteBuf.EMPTY.readBuffer(peer, 8));
            assertEquals(0, ByteBuf.EMPTY.writeBuffer(peer, 8));
            assertEquals(0, ByteBuf.EMPTY.getBuffer(0, peer, 0));
            assertEquals(0, ByteBuf.EMPTY.setBuffer(0, peer, 0));
            assertEquals(0, peer.readerIndex());
            assertEquals(2, peer.writerIndex());
            assertEquals(1, peer.refCnt());
            assertArrayEquals(new byte[] { 3, 5 }, peer.asByteArray());
            assertEquals(0, ByteBuf.EMPTY.readBuffer(ByteBuf.EMPTY, 1));
            assertEquals(0, ByteBuf.EMPTY.writeBuffer(ByteBuf.EMPTY, 1));
        } finally {
            peer.free();
        }
    }

    @Test
    public void invalidRangesDoNotCorruptTheSharedEmptyBuffer() {
        ByteBuf empty = ByteBuf.EMPTY;
        assertThrows(IllegalArgumentException.class, () -> empty.skipReadableBytes(-1));
        assertThrows(IllegalArgumentException.class, () -> empty.skipWritableBytes(-1));
        assertThrows(IndexOutOfBoundsException.class, () -> empty.skipReadableBytes(1));
        assertThrows(BufferOverflowException.class, () -> empty.skipWritableBytes(1));
        assertThrows(IndexOutOfBoundsException.class, () -> empty.slice(1, 0));
        assertThrows(IndexOutOfBoundsException.class, () -> empty.copy(0, 1));
        assertThrows(IllegalArgumentException.class, () -> empty.copy(0, -1));
        assertThrows(IndexOutOfBoundsException.class, () -> empty.sliceOff(1));
        assertZeroIndexes(empty);
        assertEquals(1, empty.refCnt());
    }

    @Test
    public void copyOwnsItsLifetimeAndPreservesByteOrder() {
        ByteBuf empty = ByteBuf.EMPTY;
        ByteOrder original = empty.order();

        try {
            for (ByteOrder order : new ByteOrder[] { ByteOrder.BIG_ENDIAN, ByteOrder.LITTLE_ENDIAN }) {
                assertSame(empty, empty.order(order));
                ByteBuf copy = empty.copy();
                try {
                    assertNotSame(empty, copy);
                    assertSame(order, copy.order());
                    assertZeroIndexes(copy);
                } finally {
                    assertTrue(copy.release());
                }
                assertEquals(1, empty.refCnt());
            }
        } finally {
            empty.order(original);
        }
    }

    @Test
    public void defaultTextAndScanOperationsRemainEmpty() {
        assertEquals("", ByteBuf.EMPTY.readString(0, StandardCharsets.UTF_8));
        assertEquals("", ByteBuf.EMPTY.getString(0, 0, StandardCharsets.UTF_8));
        assertEquals(-1, ByteBuf.EMPTY.expect((byte) 13));
        assertEquals(-1, ByteBuf.EMPTY.expectLast((byte) 13));
        assertFalse(ByteBuf.EMPTY.hasLine());
        assertNull(ByteBuf.EMPTY.readLine());
        assertNull(ByteBuf.EMPTY.readLineBuffer());
    }

    private static void assertPrimitiveFailures(Class<? extends Throwable> failure, Executable... operations) {
        for (Executable operation : operations) {
            assertThrowsExactly(failure, operation);
            assertZeroIndexes(ByteBuf.EMPTY);
        }
    }

    private static void assertZeroIndexes(ByteBuf buffer) {
        assertEquals(0, buffer.capacity());
        assertEquals(0, buffer.readerIndex());
        assertEquals(0, buffer.writerIndex());
        assertEquals(0, buffer.readableBytes());
        assertEquals(0, buffer.writableBytes());
        assertEquals(0, buffer.readBytes());
        assertEquals(0, buffer.writtenBytes());
    }
}
