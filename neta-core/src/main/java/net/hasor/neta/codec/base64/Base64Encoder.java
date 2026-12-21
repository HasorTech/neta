/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.base64;
import java.util.Objects;
import net.hasor.neta.bytebuf.ByteBuf;

/**
 * Incremental Base64 encoder. Send {@link ByteBuf#LAST} or mark the final
 * chunk with {@link ByteBuf#last(ByteBuf)} to pad and reset on a
 * persistent connection. An orderly output close also pads the final group.
 * Install one instance per stream. MIME wraps at 76 characters with CRLF.
 */
public final class Base64Encoder extends Base64Handler {
    private static final String  ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
    private final        String  alphabet;
    private final        boolean mime;
    private              int     column;
    private              int     bits;
    private              int     count;

    public Base64Encoder() {
        this(Base64Mode.STANDARD);
    }

    public Base64Encoder(Base64Mode mode) {
        Objects.requireNonNull(mode, "mode");
        this.alphabet = ALPHABET + (mode == Base64Mode.URL_SAFE ? "-_" : "+/");
        this.mime = mode == Base64Mode.MIME;
    }

    @Override
    protected ByteBuf transform(ByteBuf input, int size, boolean last) {
        int length = (this.count + size + (last ? 2 : 0)) / 3 * 4;
        if (this.mime && length > 0) {
            length += (this.column + length - 1) / 76 * 2;
        }
        byte[] out = new byte[length];
        int offset = 0;
        while (size > 0) {
            this.bits = (this.bits << 8) | (input.readByte() & 255);
            this.count++;
            size--;
            if (this.count == 3) {
                offset = this.group(out, offset);
            }
        }
        if (last) {
            if (this.count > 0) {
                this.group(out, offset);
            }
            this.column = 0;
        }
        return length == 0 ? ByteBuf.EMPTY : ByteBuf.wrap(out);
    }

    private int group(byte[] out, int offset) {
        if (this.mime) {
            if (this.column == 76) {
                out[offset++] = '\r';
                out[offset++] = '\n';
                this.column = 0;
            }
            this.column += 4;
        }
        int word = this.bits << ((3 - this.count) * 8);
        out[offset++] = (byte) this.alphabet.charAt(word >>> 18);
        out[offset++] = (byte) this.alphabet.charAt((word >>> 12) & 63);
        out[offset++] = (byte) (this.count < 2 ? '=' : this.alphabet.charAt((word >>> 6) & 63));
        out[offset++] = (byte) (this.count < 3 ? '=' : this.alphabet.charAt(word & 63));
        this.bits = 0;
        this.count = 0;
        return offset;
    }
}
