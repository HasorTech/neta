/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.bytebuf;
import java.nio.BufferOverflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Objects;

/**
 * Immortal zero-capacity buffer. Its construction must not initialize another
 * ByteBuf implementation: those implementations initialize ByteBuf first.
 */
final class EmptyByteBuf implements ByteBuf {
    private final byte[]    bytes     = new byte[0];
    private       ByteOrder byteOrder = ByteOrder.BIG_ENDIAN;

    @Override
    public boolean isLast() {
        return this == ByteBuf.LAST;
    }

    @Override
    public ByteBufAllocator alloc() {
        return null;
    }

    @Override
    public int readerIndex() {
        return 0;
    }

    @Override
    public int writerIndex() {
        return 0;
    }

    @Override
    public int capacity() {
        return 0;
    }

    @Override
    public byte[] asByteArray() {
        return this.bytes;
    }

    @Override
    public boolean isDirect() {
        return false;
    }

    @Override
    public ByteBuf copy() {
        return ByteBuf.wrap(new byte[0]).order(this.byteOrder);
    }

    @Override
    public ByteBuf copy(int offset, int length) {
        checkRange(offset, length);
        return this;
    }

    @Override
    public ByteBuf slice(int offset, int length) {
        checkRange(offset, length);
        return this;
    }

    @Override
    public ByteBuf asReadOnly() {
        return this;
    }

    @Override
    public ByteOrder order() {
        return this.byteOrder;
    }

    @Override
    public ByteBuf order(ByteOrder newOrder) {
        this.byteOrder = Objects.requireNonNull(newOrder, "newOrder");
        return this;
    }

    @Override
    public int refCnt() {
        return 1;
    }

    @Override
    public ByteBuf retain() {
        return this;
    }

    @Override
    public ByteBuf retain(int increment) {
        return this;
    }

    @Override
    public boolean release() {
        return false;
    }

    @Override
    public boolean release(int decrement) {
        return false;
    }

    @Override
    public void free() {
        // The shared empty buffer owns no releasable storage.
    }

    @Override
    public boolean isFree() {
        return false;
    }

    @Override
    public int readableBytes() {
        return 0;
    }

    @Override
    public int readBytes() {
        return 0;
    }

    @Override
    public int writableBytes() {
        return 0;
    }

    @Override
    public int writtenBytes() {
        return 0;
    }

    @Override
    public ByteBuf markReader() {
        return this;
    }

    @Override
    public ByteBuf markWriter() {
        return this;
    }

    @Override
    public ByteBuf resetReader() {
        return this;
    }

    @Override
    public ByteBuf resetWriter() {
        return this;
    }

    @Override
    public void discardReadBytes() {
        // Both indexes are permanently zero.
    }

    @Override
    public ByteBuf sliceOff(int splitOffset) {
        checkRange(splitOffset, 0);
        return this;
    }

    @Override
    public ByteBuf skipReadableBytes(int length) {
        checkRange(0, length);
        return this;
    }

    @Override
    public ByteBuf skipWritableBytes(int length) {
        checkNonnegative(length);
        if (length != 0) {
            throw new BufferOverflowException();
        }

        return this;
    }

    @Override
    public int writeBytes(byte[] src, int off, int len) {
        checkNonnegative(len);
        System.arraycopy(src, off, this.bytes, 0, 0);
        return 0;
    }

    @Override
    public int writeBuffer(ByteBuffer src, int len) {
        checkNonnegative(len);
        src.get(this.bytes, 0, 0);
        return 0;
    }

    @Override
    public int writeBuffer(ByteBuf src, int len) {
        checkNonnegative(len);
        src.readBytes(this.bytes, 0, 0);
        return 0;
    }

    @Override
    public void writeByte(byte n) {
        throw new BufferOverflowException();
    }

    @Override
    public void writeInt16(short n) {
        throw new BufferOverflowException();
    }

    @Override
    public void writeInt24(int n) {
        throw new BufferOverflowException();
    }

    @Override
    public void writeInt32(int n) {
        throw new BufferOverflowException();
    }

    @Override
    public void writeUInt32(long n) {
        throw new BufferOverflowException();
    }

    @Override
    public void writeInt64(long n) {
        throw new BufferOverflowException();
    }

    @Override
    public void writeFloat32(float n) {
        throw new BufferOverflowException();
    }

    @Override
    public void writeFloat64(double n) {
        throw new BufferOverflowException();
    }

    @Override
    public void setBytes(int offset, byte[] src) {
        setBytes(offset, src, 0, src.length);
    }

    @Override
    public void setBytes(int offset, byte[] src, int srcOffset, int srcLen) {
        checkRange(offset, srcLen);
        System.arraycopy(src, srcOffset, this.bytes, 0, 0);
    }

    @Override
    public int setBuffer(int offset, ByteBuffer src, int srcLen) {
        checkRange(offset, srcLen);
        return writeBuffer(src, 0);
    }

    @Override
    public int setBuffer(int offset, ByteBuf src, int srcLen) {
        checkRange(offset, srcLen);
        return writeBuffer(src, 0);
    }

    @Override
    public void setByte(int offset, byte n) {
        throw outOfRange(offset);
    }

    @Override
    public void setInt16(int offset, short n) {
        throw outOfRange(offset);
    }

    @Override
    public void setInt24(int offset, int n) {
        throw outOfRange(offset);
    }

    @Override
    public void setInt32(int offset, int n) {
        throw outOfRange(offset);
    }

    @Override
    public void setInt64(int offset, long n) {
        throw outOfRange(offset);
    }

    @Override
    public void setFloat32(int offset, float n) {
        throw outOfRange(offset);
    }

    @Override
    public void setFloat64(int offset, double n) {
        throw outOfRange(offset);
    }

    @Override
    public int readBytes(byte[] dst, int off, int len) {
        checkNonnegative(len);
        System.arraycopy(this.bytes, 0, dst, off, 0);
        return 0;
    }

    @Override
    public int readBuffer(ByteBuffer dst, int len) {
        checkNonnegative(len);
        dst.put(this.bytes, 0, 0);
        return 0;
    }

    @Override
    public int readBuffer(ByteBuf dst, int len) {
        checkNonnegative(len);
        dst.writeBytes(this.bytes, 0, 0);
        return 0;
    }

    @Override
    public byte readByte() {
        throw outOfRange(0);
    }

    @Override
    public short readInt16() {
        throw outOfRange(0);
    }

    @Override
    public int readInt24() {
        throw outOfRange(0);
    }

    @Override
    public int readInt32() {
        throw outOfRange(0);
    }

    @Override
    public long readInt64() {
        throw outOfRange(0);
    }

    @Override
    public float readFloat32() {
        throw outOfRange(0);
    }

    @Override
    public double readFloat64() {
        throw outOfRange(0);
    }

    @Override
    public short readUInt8() {
        throw outOfRange(0);
    }

    @Override
    public int readUInt16() {
        throw outOfRange(0);
    }

    @Override
    public int readUInt24() {
        throw outOfRange(0);
    }

    @Override
    public long readUInt32() {
        throw outOfRange(0);
    }

    @Override
    public int getBytes(int offset, byte[] dst, int dstOffset, int dstLen) {
        checkRange(offset, dstLen);
        System.arraycopy(this.bytes, 0, dst, dstOffset, 0);
        return 0;
    }

    @Override
    public int getBuffer(int offset, ByteBuffer dst, int dstLen) {
        checkRange(offset, dstLen);
        return readBuffer(dst, 0);
    }

    @Override
    public int getBuffer(int offset, ByteBuf dst, int dstLen) {
        checkRange(offset, dstLen);
        return readBuffer(dst, 0);
    }

    @Override
    public byte getByte(int offset) {
        throw outOfRange(offset);
    }

    @Override
    public short getInt16(int offset) {
        throw outOfRange(offset);
    }

    @Override
    public int getInt24(int offset) {
        throw outOfRange(offset);
    }

    @Override
    public int getInt32(int offset) {
        throw outOfRange(offset);
    }

    @Override
    public long getInt64(int offset) {
        throw outOfRange(offset);
    }

    @Override
    public float getFloat32(int offset) {
        throw outOfRange(offset);
    }

    @Override
    public double getFloat64(int offset) {
        throw outOfRange(offset);
    }

    @Override
    public short getUInt8(int offset) {
        throw outOfRange(offset);
    }

    @Override
    public int getUInt16(int offset) {
        throw outOfRange(offset);
    }

    @Override
    public int getUInt24(int offset) {
        throw outOfRange(offset);
    }

    @Override
    public long getUInt32(int offset) {
        throw outOfRange(offset);
    }

    private static void checkNonnegative(int value) {
        if (value < 0) {
            throw new IllegalArgumentException("negative index or length: " + value);
        }
    }

    private static void checkRange(int offset, int length) {
        checkNonnegative(offset);
        checkNonnegative(length);
        if (offset != 0 || length != 0) {
            throw new IndexOutOfBoundsException("empty buffer");
        }
    }

    private static IndexOutOfBoundsException outOfRange(int offset) {
        checkNonnegative(offset);
        return new IndexOutOfBoundsException("empty buffer");
    }
}
