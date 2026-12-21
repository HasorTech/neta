/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.base64;
import java.util.Objects;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.BadFrameException;

/**
 * Incremental Base64 decoder. A {@linkplain ByteBuf#isLast() final chunk} or input EOF validates the
 * final group. Unpadded tails of two or three characters are accepted. Only
 * MIME permits whitespace. Install one instance per stream.
 */
public final class Base64Decoder extends Base64Handler {
    private final Base64Mode mode;
    private       int        bits;
    private       int        count;
    // After xx= another '=' is mandatory. After padding, only the boundary is legal.
    private       int        padding;

    public Base64Decoder() {
        this(Base64Mode.STANDARD);
    }

    public Base64Decoder(Base64Mode mode) {
        this.mode = Objects.requireNonNull(mode, "mode");
    }

    @Override
    protected ByteBuf transform(ByteBuf input, int size, boolean last) {
        byte[] out = new byte[(size + this.count + 3) / 4 * 3];
        int offset = 0;
        while (size-- > 0) {
            int ch = input.readByte() & 255;
            if (this.mode == Base64Mode.MIME && (ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n')) {
                continue;
            }
            if (this.padding != 0) {
                if (this.padding != 1 || ch != '=') {
                    throw new BadFrameException("Data after Base64 padding");
                }
                this.padding = 2;
                offset = this.tail(out, offset);
            } else if (ch == '=') {
                if (this.count == 2) {
                    this.padding = 1;
                } else if (this.count == 3) {
                    this.padding = 2;
                    offset = this.tail(out, offset);
                } else {
                    throw new BadFrameException("Misplaced Base64 padding");
                }
            } else {
                this.bits = (this.bits << 6) | this.digit(ch);
                if (++this.count == 4) {
                    out[offset++] = (byte) (this.bits >>> 16);
                    out[offset++] = (byte) (this.bits >>> 8);
                    out[offset++] = (byte) this.bits;
                    this.count = 0;
                    this.bits = 0;
                }
            }
        }

        if (last) {
            if (this.padding == 1 || this.count == 1) {
                throw new BadFrameException("Incomplete Base64 group");
            }
            offset = this.tail(out, offset);
            this.padding = 0;
        }
        if (offset == 0) {
            return ByteBuf.EMPTY;
        }
        return ByteBuf.wrap(out, true).skipWritableBytes(offset).markWriter();
    }

    private int tail(byte[] out, int offset) {
        if (this.count == 2) {
            out[offset++] = (byte) (this.bits >>> 4);
        } else if (this.count == 3) {
            out[offset++] = (byte) (this.bits >>> 10);
            out[offset++] = (byte) (this.bits >>> 2);
        }
        this.bits = 0;
        this.count = 0;
        return offset;
    }

    private int digit(int ch) {
        if (ch >= 'A' && ch <= 'Z') {
            return ch - 'A';
        }
        if (ch >= 'a' && ch <= 'z') {
            return ch - 'a' + 26;
        }
        if (ch >= '0' && ch <= '9') {
            return ch - '0' + 52;
        }
        boolean url = this.mode == Base64Mode.URL_SAFE;
        if (ch == (url ? '-' : '+')) {
            return 62;
        }
        if (ch == (url ? '_' : '/')) {
            return 63;
        }
        throw new BadFrameException("Invalid Base64 character " + ch);
    }
}
