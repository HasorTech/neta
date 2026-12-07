/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.function.Release;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.bytebuf.StringView;

final class HttpCharSequences {
    private HttpCharSequences() {
    }

    static String materialize(CharSequence value) {
        if (value == null) {
            return null;
        }
        if (value instanceof String) {
            return (String) value;
        }
        if (value instanceof StringView view) {
            String resolved = view.resolve();
            view.release();
            return resolved;
        }

        String resolved = value.toString();
        if (value instanceof Release) {
            ((Release) value).release();
        }
        return resolved;
    }

    static void release(CharSequence value) {
        if (value instanceof Release) {
            ((Release) value).release();
        }
    }

    static boolean equalsIgnoreCase(CharSequence left, CharSequence right) {
        if (left == right) {
            return true;
        }
        if (left == null || right == null) {
            return false;
        }
        if (left.length() != right.length()) {
            return false;
        }

        // HTTP field names and tokens fold only ASCII letters.
        for (int i = 0; i < left.length(); i++) {
            char c1 = left.charAt(i);
            char c2 = right.charAt(i);
            if (c1 == c2) {
                continue;
            }

            if (c1 >= 'A' && c1 <= 'Z') {
                c1 = (char) (c1 + 32);
            }
            if (c2 >= 'A' && c2 <= 'Z') {
                c2 = (char) (c2 + 32);
            }
            if (c1 != c2) {
                return false;
            }
        }

        return true;
    }

    static boolean equalsIgnoreCase(ByteBuf source, int offset, int length, CharSequence right) {
        if (source == null || right == null) {
            return false;
        }
        if (length != right.length()) {
            return false;
        }

        return ByteBufUtils.equalsAsciiIgnoreCase(source, offset, right);
    }

    static boolean containsTokenIgnoreCase(ByteBuf source, int offset, int length, CharSequence expected) {
        return source != null && containsTokenIgnoreCase(source, null, offset, offset + length, expected);
    }

    static boolean containsTokenIgnoreCase(CharSequence source, CharSequence expected) {
        return source != null && containsTokenIgnoreCase(null, source, 0, source.length(), expected);
    }

    private static boolean containsTokenIgnoreCase(ByteBuf source, CharSequence text, int offset, int end, CharSequence expected) {
        if (StringUtils.isEmpty(expected)) {
            return false;
        }

        while (offset < end) {
            while (offset < end && (ows(characterAt(source, text, offset)) || characterAt(source, text, offset) == ',')) {
                offset++;
            }

            int start = offset;
            offset = nextListComma(source, text, start, end);
            int tokenEnd = offset;
            while (tokenEnd > start && ows(characterAt(source, text, tokenEnd - 1))) {
                tokenEnd--;
            }

            if (tokenEnd - start == expected.length()) {
                int i = 0;
                while (i < expected.length()) {
                    int left = characterAt(source, text, start + i);
                    int right = expected.charAt(i);
                    left = left >= 'A' && left <= 'Z' ? left + 32 : left;
                    right = right >= 'A' && right <= 'Z' ? right + 32 : right;
                    if (left != right) {
                        break;
                    }

                    i++;
                }
                if (i == expected.length()) {
                    return true;
                }
            }
        }

        return false;
    }

    // A comma inside a quoted extension value belongs to that list member.
    static int nextListComma(ByteBuf source, CharSequence text, int offset, int end) {
        boolean quoted = false;
        while (offset < end) {
            int ch = characterAt(source, text, offset);
            if (ch == ',' && !quoted) {
                break;
            }

            if (ch == '\\' && quoted && offset + 1 < end) {
                offset++;
            } else if (ch == '"') {
                quoted = !quoted;
            }
            offset++;
        }

        return offset;
    }

    private static int characterAt(ByteBuf source, CharSequence text, int offset) {
        return source != null ? source.getUInt8(offset) : text.charAt(offset);
    }

    private static boolean ows(int value) {
        return value == ' ' || value == '\t';
    }

    static long parseLong(CharSequence value) {
        if (value == null) {
            throw new NumberFormatException("null");
        }

        int start = 0;
        int end = value.length();

        while (start < end && Character.isWhitespace(value.charAt(start))) {
            start++;
        }
        while (end > start && Character.isWhitespace(value.charAt(end - 1))) {
            end--;
        }
        if (start >= end) {
            throw new NumberFormatException("blank");
        }

        long result = 0;
        for (int i = start; i < end; i++) {
            char ch = value.charAt(i);
            if (ch < '0' || ch > '9') {
                throw new NumberFormatException(value.toString());
            }

            result = result * 10 + (ch - '0');
        }

        return result;
    }

    static long parseLong(ByteBuf source, int offset, int length) {
        if (source == null) {
            throw new NumberFormatException("null");
        }

        int start = offset;
        int end = offset + length;

        while (start < end && Character.isWhitespace((char) (source.getByte(start) & 0xFF))) {
            start++;
        }
        while (end > start && Character.isWhitespace((char) (source.getByte(end - 1) & 0xFF))) {
            end--;
        }
        if (start >= end) {
            throw new NumberFormatException("blank");
        }

        long result = 0;
        for (int i = start; i < end; i++) {
            char ch = (char) (source.getByte(i) & 0xFF);
            if (ch < '0' || ch > '9') {
                throw new NumberFormatException("invalid ascii long");
            }

            result = result * 10 + (ch - '0');
        }

        return result;
    }
}
