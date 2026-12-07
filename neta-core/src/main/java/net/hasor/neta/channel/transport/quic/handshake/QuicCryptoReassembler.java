/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.handshake;
import java.util.Arrays;
import java.util.BitSet;
import net.hasor.neta.channel.transport.quic.QuicErrorCode;
import net.hasor.neta.channel.transport.quic.QuicException;

/** Bounded CRYPTO bytes for one encryption level. */
public final class QuicCryptoReassembler {
    public static final  int    DEFAULT_LIMIT   = 512 * 1024;
    private static final int    MIN_CAPACITY    = 4096;
    private static final long   MAX_OFFSET      = (1L << 62) - 1;
    private final        int    limit;
    private              byte[] bytes;
    private              BitSet received        = new BitSet();
    private              int    contiguous;
    private              int    end;
    private              long   readOffset;
    private              int    head;
    private              long   completedLength = -1;

    public QuicCryptoReassembler(int limit) {
        if (limit < MIN_CAPACITY) {
            throw new IllegalArgumentException("CRYPTO buffer must support at least 4096 bytes");
        }
        this.limit = limit;
    }

    public void append(long offset, byte[] source, int start, int length) throws QuicException {
        boolean invalidStreamRange = offset < 0 || offset > MAX_OFFSET || length < 0 || length > MAX_OFFSET - offset;
        if (invalidStreamRange || start < 0 || start > source.length || length > source.length - start) {
            throw new QuicException(QuicErrorCode.FRAME_ENCODING_ERROR, "Invalid CRYPTO offset or length");
        }
        if (length == 0) {
            return;
        }

        long fragmentEnd = offset + length;
        if (this.completedLength >= 0) {
            if (fragmentEnd > this.completedLength) {
                throw new QuicException(QuicErrorCode.PROTOCOL_VIOLATION, "New CRYPTO data at a completed encryption level");
            }
            return;
        }
        if (fragmentEnd <= this.readOffset) {
            return; // Retransmission of bytes already passed to TLS.
        }
        if (fragmentEnd - this.readOffset > this.limit) {
            throw new QuicException(QuicErrorCode.CRYPTO_BUFFER_EXCEEDED, "CRYPTO reassembly buffer exceeded");
        }
        if (offset < this.readOffset) {
            int consumed = (int) (this.readOffset - offset);
            start += consumed;
            length -= consumed;
            offset = this.readOffset;
        }
        int from = (int) (offset - this.readOffset);
        int to = (int) (fragmentEnd - this.readOffset);
        ensureCapacity(to);
        int first = index(from);
        int firstLength = Math.min(length, this.bytes.length - first);
        validateOverlap(first, source, start, firstLength);
        validateOverlap(0, source, start + firstLength, length - firstLength);
        System.arraycopy(source, start, this.bytes, first, firstLength);
        System.arraycopy(source, start + firstLength, this.bytes, 0, length - firstLength);
        this.received.set(first, first + firstLength);
        this.received.set(0, length - firstLength);
        this.end = Math.max(this.end, to);
        while (this.contiguous < this.end) {
            int next = index(this.contiguous);
            int present = Math.min(this.received.nextClearBit(next), this.bytes.length) - next;
            if (present == 0) {
                break;
            }
            this.contiguous += Math.min(present, this.end - this.contiguous);
        }
    }

    private void ensureCapacity(int required) {
        if (this.bytes != null && required <= this.bytes.length) {
            return;
        }
        int capacity = (int) Math.min(this.limit, Math.max(required, this.bytes == null ? MIN_CAPACITY : this.bytes.length * 2L));
        byte[] expanded = new byte[capacity];
        if (this.head == 0) {
            if (this.bytes != null) {
                System.arraycopy(this.bytes, 0, expanded, 0, this.end);
            }
        } else {
            copyPrefixTo(expanded, this.end);
            BitSet moved = new BitSet();
            for (int bit = this.received.nextSetBit(0); bit >= 0; bit = this.received.nextSetBit(bit + 1)) {
                moved.set(bit >= this.head ? bit - this.head : this.bytes.length - this.head + bit);
            }
            this.received = moved;
            this.head = 0;
        }
        this.bytes = expanded;
    }

    private int index(int relative) {
        int tail = this.bytes.length - this.head;
        return relative < tail ? this.head + relative : relative - tail;
    }

    private void validateOverlap(int from, byte[] source, int start, int length) throws QuicException {
        int end = from + length;
        for (int pos = from; pos < end; ) {
            int overlap = this.received.nextSetBit(pos);
            if (overlap < 0 || overlap >= end) {
                return;
            }
            int until = Math.min(this.received.nextClearBit(overlap), end);
            if (!Arrays.equals(this.bytes, overlap, until, source, start + (overlap - from), start + (until - from))) {
                throw new QuicException(QuicErrorCode.PROTOCOL_VIOLATION, "Conflicting CRYPTO retransmission");
            }
            pos = until;
        }
    }

    private void copyPrefixTo(byte[] target, int length) {
        if (length == 0) {
            return;
        }
        int first = Math.min(length, this.bytes.length - this.head);
        System.arraycopy(this.bytes, this.head, target, 0, first);
        System.arraycopy(this.bytes, 0, target, first, length - first);
    }

    public byte[] drainContiguous() {
        int length = this.contiguous;
        if (length == 0) {
            return null;
        }
        byte[] result = new byte[length];
        copyPrefixTo(result, length);
        consumeContiguous();
        return result;
    }

    public void consumeContiguous() {
        int length = this.contiguous;
        if (length == 0) {
            return;
        }
        this.readOffset += length;
        this.end -= length;
        this.contiguous = 0;
        if (this.end == 0 && this.bytes.length > MIN_CAPACITY) {
            this.bytes = null;
            this.received = new BitSet();
            this.head = 0;
            return;
        }
        int first = Math.min(length, this.bytes.length - this.head);
        this.received.clear(this.head, this.head + first);
        this.received.clear(0, length - first);
        this.head = index(length);
    }

    int retainedCapacity() {
        return this.bytes == null ? 0 : this.bytes.length;
    }

    public int contiguousLength() {
        return this.contiguous;
    }

    public int byteAt(int position) {
        if (position < 0 || position >= this.contiguous) {
            throw new IndexOutOfBoundsException();
        }
        return this.bytes[index(position)] & 255;
    }

    public byte[] copyPrefix(int length) throws QuicException {
        if (length < 0 || length > this.contiguous) {
            throw new IndexOutOfBoundsException();
        }
        if (this.end > length) {
            throw new QuicException(QuicErrorCode.PROTOCOL_VIOLATION, "Unexpected CRYPTO data after encryption level transition");
        }

        byte[] result = new byte[length];
        copyPrefixTo(result, length);
        return result;
    }

    public void finish() {
        if (isFinished()) {
            return;
        }

        this.completedLength = this.readOffset + this.contiguous;
        this.bytes = null;
        this.received = null;
        this.contiguous = 0;
        this.end = 0;
    }

    public boolean isFinished() {
        return this.completedLength >= 0;
    }
}
