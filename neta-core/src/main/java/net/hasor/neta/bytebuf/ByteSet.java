/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf;
import java.util.function.IntPredicate;

/** Immutable membership table for the 256 unsigned byte values. */
public final class ByteSet {
    private final boolean[] accepted = new boolean[256];
    private final boolean   printableAscii;

    /** Evaluates the predicate once for each unsigned byte, at construction. */
    public ByteSet(IntPredicate accepted) {
        boolean printable = true;
        for (int value = 0; value < this.accepted.length; value++) {
            this.accepted[value] = accepted.test(value);
            if (value >= 32 && value < 127 && !this.accepted[value]) {
                printable = false;
            }
        }
        this.printableAscii = printable;
    }

    /** Returns whether this set contains the given unsigned byte value. */
    public boolean contains(int value) {
        return value >= 0 && value < this.accepted.length && this.accepted[value];
    }

    /** Counts consecutive members from a reader-relative offset without advancing the buffer. */
    public int matchingPrefix(ByteBuf buffer, int offset, int length) {
        if (offset < 0 || length < 0 || offset > buffer.readableBytes() - length) {
            throw new IndexOutOfBoundsException("range outside readable bytes");
        }

        if (buffer instanceof ArraySliceByteBuf) {
            return ((ArraySliceByteBuf) buffer).matchingPrefix(this, offset, length);
        }

        if (buffer instanceof WrapArrayBuffer wrapped) {
            wrapped.checkFree();
            return matchingPrefix(wrapped.backingArray(), wrapped.readerIndex() + offset, length);
        }

        if (buffer instanceof PooledByteBuf pooled) {
            return pooled.matchingPrefix(this, offset, length);
        }
        if (buffer instanceof AutoArrayByteBuf heap) {
            heap.checkFree();
            return matchingPrefix(heap.target, heap.readerIndex() + offset, length);
        }

        return scanBuffer(buffer, offset, length);
    }

    int matchingPrefix(byte[] bytes, int start, int length) {
        int end = start + length;
        int index = start;

        if (this.printableAscii) {
            // Seven-bit lanes plus either bias cannot carry into a neighbouring octet.
            // Stop at a control, DEL or non-ASCII byte and let the membership table decide.
            while (index <= end - Long.BYTES) {
                long word = UnsafeMemory.getInt64(bytes, index, false);
                long low = word & 0x7f7f7f7f7f7f7f7fL;
                long outside = word | ~(low + 0x6060606060606060L) | (low + 0x0101010101010101L);
                long exceptions = outside & 0x8080808080808080L;
                if (exceptions != 0) {
                    index += Long.numberOfTrailingZeros(exceptions) >>> 3;
                    break;
                }
                index += Long.BYTES;
            }
        }
        while (index < end && this.accepted[bytes[index] & 0xff]) {
            index++;
        }

        return index - start;
    }

    int scanBuffer(ByteBuf buffer, int offset, int length) {
        int index = 0;
        while (index < length && this.accepted[buffer.getByte(offset + index) & 0xff]) {
            index++;
        }

        return index;
    }
}
