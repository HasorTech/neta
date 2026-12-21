/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.json;
import net.hasor.neta.codec.BadFrameException;

/** Decode one Unicode scalar at a time, including escapes split across buffers. */
final class JsonString {
    private int  remaining;
    private int  codePoint;
    private int  minimum;
    private int  escape;
    private char highSurrogate;

    boolean betweenCharacters() {
        return this.remaining == 0 && this.escape == 0 && this.highSurrogate == 0;
    }

    void append(int b, StringBuilder text) {
        if (this.remaining > 0) {
            if ((b & 0xc0) != 0x80) {
                throw new BadFrameException("Expected a UTF-8 continuation byte");
            }
            this.codePoint = (this.codePoint << 6) | (b & 63);
            if (--this.remaining == 0) {
                int cp = this.codePoint;
                if (cp < this.minimum || cp > 0x10ffff || (cp >= 0xd800 && cp <= 0xdfff)) {
                    throw new BadFrameException("Invalid UTF-8 code point");
                }
                text.appendCodePoint(cp);
            }
        } else if (this.escape > 0) {
            int digit = Character.digit(b, 16);
            if (digit < 0) {
                throw new BadFrameException("Invalid Unicode escape");
            }
            this.codePoint = (this.codePoint << 4) | digit;
            if (--this.escape == 0) {
                this.appendUnit((char) this.codePoint, text);
            }
        } else if (this.escape == -1) {
            if (b == 'u') {
                this.escape = 4;
                this.codePoint = 0;
            } else {
                this.escape = 0;
                this.appendUnit(switch (b) {
                    case '"', '\\', '/' -> (char) b;
                    case 'b' -> '\b';
                    case 'f' -> '\f';
                    case 'n' -> '\n';
                    case 'r' -> '\r';
                    case 't' -> '\t';
                    default -> throw new BadFrameException("Invalid JSON escape");
                }, text);
            }
        } else if (b == '\\') {
            this.escape = -1;
        } else if (this.highSurrogate != 0 || b < 32) {
            throw new BadFrameException("Invalid JSON string character");
        } else if (b < 128) {
            text.append((char) b);
        } else if (b >= 0xc2 && b <= 0xf4) {
            this.remaining = b < 0xe0 ? 1 : b < 0xf0 ? 2 : 3;
            this.minimum = b < 0xe0 ? 0x80 : b < 0xf0 ? 0x800 : 0x10000;
            this.codePoint = b & (0x3f >> this.remaining);
        } else {
            throw new BadFrameException("Invalid UTF-8 leading byte");
        }
    }

    private void appendUnit(char unit, StringBuilder text) {
        if (this.highSurrogate != 0) {
            if (!Character.isLowSurrogate(unit)) {
                throw new BadFrameException("Expected a low surrogate");
            }
            text.append(this.highSurrogate).append(unit);
            this.highSurrogate = 0;
        } else if (Character.isHighSurrogate(unit)) {
            this.highSurrogate = unit;
        } else if (Character.isLowSurrogate(unit)) {
            throw new BadFrameException("Unexpected low surrogate");
        } else {
            text.append(unit);
        }
    }

    /** Write the contents without surrounding quotes. Never split a surrogate pair. */
    static int escape(String text, int start, StringBuilder out) {
        int offset = start;
        while (offset < text.length() && out.length() < 8192) {
            char ch = text.charAt(offset++);
            if (ch == '"' || ch == '\\') {
                out.append('\\').append(ch);
            } else if (ch < 32) {
                out.append("\\u00").append(Character.forDigit(ch >> 4, 16)).append(Character.forDigit(ch & 15, 16));
            } else if (Character.isSurrogate(ch)) {
                if (offset == text.length() || !Character.isSurrogatePair(ch, text.charAt(offset))) {
                    throw new BadFrameException("Unpaired surrogate");
                }
                out.append(ch).append(text.charAt(offset++));
            } else {
                out.append(ch);
            }
        }
        return offset;
    }
}
