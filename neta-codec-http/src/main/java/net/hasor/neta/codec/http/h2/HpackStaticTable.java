/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.codec.http.HttpHeaderNames;

/**
 * HPACK static table defined by RFC 7541 Appendix A.
 * <p>
 * The static table consists of 61 predefined header field entries that are always available to the decoder.
 * <p>
 * Entries sharing a field name are contiguous in the static table.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-02-20
 */
final class HpackStaticTable {
    /** Maps a header name to its first matching index, using 1-based indexing. */
    private static final Map<String, Integer> NAME_INDEX_MAP;
    // @formatter:off
    /** Static table entries using 1-based indexing; slot 0 is unused. */
    private static final HpackHeaderField[] STATIC_TABLE = {
            /* 0  */ null, // Placeholder; HPACK uses 1-based indexing.
            /* 1  */ new HpackHeaderField(HttpHeaderNames.PSEUDO_AUTHORITY, ""),
            /* 2  */ new HpackHeaderField(HttpHeaderNames.PSEUDO_METHOD, "GET"),
            /* 3  */ new HpackHeaderField(HttpHeaderNames.PSEUDO_METHOD, "POST"),
            /* 4  */ new HpackHeaderField(HttpHeaderNames.PSEUDO_PATH, "/"),
            /* 5  */ new HpackHeaderField(HttpHeaderNames.PSEUDO_PATH, "/index.html"),
            /* 6  */ new HpackHeaderField(HttpHeaderNames.PSEUDO_SCHEME, "http"),
            /* 7  */ new HpackHeaderField(HttpHeaderNames.PSEUDO_SCHEME, "https"),
            /* 8  */ new HpackHeaderField(HttpHeaderNames.PSEUDO_STATUS, "200"),
            /* 9  */ new HpackHeaderField(HttpHeaderNames.PSEUDO_STATUS, "204"),
            /* 10 */ new HpackHeaderField(HttpHeaderNames.PSEUDO_STATUS, "206"),
            /* 11 */ new HpackHeaderField(HttpHeaderNames.PSEUDO_STATUS, "304"),
            /* 12 */ new HpackHeaderField(HttpHeaderNames.PSEUDO_STATUS, "400"),
            /* 13 */ new HpackHeaderField(HttpHeaderNames.PSEUDO_STATUS, "404"),
            /* 14 */ new HpackHeaderField(HttpHeaderNames.PSEUDO_STATUS, "500"),
            /* 15 */ new HpackHeaderField(HttpHeaderNames.ACCEPT_CHARSET, ""),
            /* 16 */ new HpackHeaderField(HttpHeaderNames.ACCEPT_ENCODING, "gzip, deflate"),
            /* 17 */ new HpackHeaderField(HttpHeaderNames.ACCEPT_LANGUAGE, ""),
            /* 18 */ new HpackHeaderField(HttpHeaderNames.ACCEPT_RANGES, ""),
            /* 19 */ new HpackHeaderField(HttpHeaderNames.ACCEPT, ""),
            /* 20 */ new HpackHeaderField(HttpHeaderNames.ACCESS_CONTROL_ALLOW_ORIGIN, ""),
            /* 21 */ new HpackHeaderField(HttpHeaderNames.AGE, ""),
            /* 22 */ new HpackHeaderField(HttpHeaderNames.ALLOW, ""),
            /* 23 */ new HpackHeaderField(HttpHeaderNames.AUTHORIZATION, ""),
            /* 24 */ new HpackHeaderField(HttpHeaderNames.CACHE_CONTROL, ""),
            /* 25 */ new HpackHeaderField(HttpHeaderNames.CONTENT_DISPOSITION, ""),
            /* 26 */ new HpackHeaderField(HttpHeaderNames.CONTENT_ENCODING, ""),
            /* 27 */ new HpackHeaderField(HttpHeaderNames.CONTENT_LANGUAGE, ""),
            /* 28 */ new HpackHeaderField(HttpHeaderNames.CONTENT_LENGTH, ""),
            /* 29 */ new HpackHeaderField(HttpHeaderNames.CONTENT_LOCATION, ""),
            /* 30 */ new HpackHeaderField(HttpHeaderNames.CONTENT_RANGE, ""),
            /* 31 */ new HpackHeaderField(HttpHeaderNames.CONTENT_TYPE, ""),
            /* 32 */ new HpackHeaderField(HttpHeaderNames.COOKIE, ""),
            /* 33 */ new HpackHeaderField(HttpHeaderNames.DATE, ""),
            /* 34 */ new HpackHeaderField(HttpHeaderNames.ETAG, ""),
            /* 35 */ new HpackHeaderField(HttpHeaderNames.EXPECT, ""),
            /* 36 */ new HpackHeaderField(HttpHeaderNames.EXPIRES, ""),
            /* 37 */ new HpackHeaderField(HttpHeaderNames.FROM, ""),
            /* 38 */ new HpackHeaderField(HttpHeaderNames.HOST, ""),
            /* 39 */ new HpackHeaderField(HttpHeaderNames.IF_MATCH, ""),
            /* 40 */ new HpackHeaderField(HttpHeaderNames.IF_MODIFIED_SINCE, ""),
            /* 41 */ new HpackHeaderField(HttpHeaderNames.IF_NONE_MATCH, ""),
            /* 42 */ new HpackHeaderField(HttpHeaderNames.IF_RANGE, ""),
            /* 43 */ new HpackHeaderField(HttpHeaderNames.IF_UNMODIFIED_SINCE, ""),
            /* 44 */ new HpackHeaderField(HttpHeaderNames.LAST_MODIFIED, ""),
            /* 45 */ new HpackHeaderField(HttpHeaderNames.LINK, ""),
            /* 46 */ new HpackHeaderField(HttpHeaderNames.LOCATION, ""),
            /* 47 */ new HpackHeaderField(HttpHeaderNames.MAX_FORWARDS, ""),
            /* 48 */ new HpackHeaderField(HttpHeaderNames.PROXY_AUTHENTICATE, ""),
            /* 49 */ new HpackHeaderField(HttpHeaderNames.PROXY_AUTHORIZATION, ""),
            /* 50 */ new HpackHeaderField(HttpHeaderNames.RANGE, ""),
            /* 51 */ new HpackHeaderField(HttpHeaderNames.REFERER, ""),
            /* 52 */ new HpackHeaderField(HttpHeaderNames.REFRESH, ""),
            /* 53 */ new HpackHeaderField(HttpHeaderNames.RETRY_AFTER, ""),
            /* 54 */ new HpackHeaderField(HttpHeaderNames.SERVER, ""),
            /* 55 */ new HpackHeaderField(HttpHeaderNames.SET_COOKIE, ""),
            /* 56 */ new HpackHeaderField(HttpHeaderNames.STRICT_TRANSPORT_SECURITY, ""),
            /* 57 */ new HpackHeaderField(HttpHeaderNames.TRANSFER_ENCODING, ""),
            /* 58 */ new HpackHeaderField(HttpHeaderNames.USER_AGENT, ""),
            /* 59 */ new HpackHeaderField(HttpHeaderNames.VARY, ""),
            /* 60 */ new HpackHeaderField(HttpHeaderNames.VIA, ""),
            /* 61 */ new HpackHeaderField(HttpHeaderNames.WWW_AUTHENTICATE, ""), };
    // @formatter:on

    /** Number of static table entries, covering indices 1..61. */
    public static final int LENGTH = STATIC_TABLE.length - 1;

    private static final int[]    FIRST          = new int[LENGTH + 1];
    private static final byte[][] RAW_VALUES     = new byte[LENGTH + 1][];
    private static final byte[][] HUFFMAN_VALUES = new byte[LENGTH + 1][];

    static {
        NAME_INDEX_MAP = new HashMap<>(64);
        for (int i = 1; i <= LENGTH; i++) {
            HpackHeaderField field = STATIC_TABLE[i];
            Integer first = NAME_INDEX_MAP.putIfAbsent(field.name(), i);
            FIRST[i] = first != null ? first : i;
            if (!field.value().isEmpty()) {
                RAW_VALUES[i] = field.value().getBytes(StandardCharsets.ISO_8859_1);
                HUFFMAN_VALUES[i] = HpackHuffman.encode(field.value());
            }
        }
    }

    private HpackStaticTable() {
    }

    /**
     * Returns the static table entry for the specified 1-based index.
     * @param index the 1-based index, in the range 1..61
     * @return the header field entry
     * @throws HpackDecodingException if the index is out of range
     */
    public static HpackHeaderField get(int index) {
        if (index < 1 || index >= STATIC_TABLE.length) {
            throw new HpackDecodingException("HPACK: invalid static table index " + index);
        }
        return STATIC_TABLE[index];
    }

    /**
     * Finds the index of a header name in the static table.
     * Returns the first matching 1-based index, or -1 when there is no match.
     * This lookup is implemented with a HashMap and runs in O(1).
     * @param name the header name
     * @return the matching index, or -1 when not found
     */
    public static int findName(String name) {
        Integer idx = NAME_INDEX_MAP.get(name);
        return idx != null ? idx : -1;
    }

    /** Finds an exact value among entries for a known static field name. */
    static int findNameValue(int first, String value) {
        for (int i = first; i > 0 && i <= LENGTH && FIRST[i] == first; i++) {
            if (StringUtils.equals(STATIC_TABLE[i].value(), value)) {
                return i;
            }
        }
        return -1;
    }

    /** Matches only public table constants. A literal keeps its original indexing policy. */
    static String literalValue(int nameIndex, byte[] bytes, int offset, int length, boolean huffman) {
        if (nameIndex <= 0 || nameIndex > LENGTH || RAW_VALUES[nameIndex] == null) {
            return null;
        }

        int first = FIRST[nameIndex];
        byte[][] values = huffman ? HUFFMAN_VALUES : RAW_VALUES;
        for (int i = first; i <= LENGTH && FIRST[i] == first; i++) {
            byte[] value = values[i];
            if (value.length == length && Arrays.equals(bytes, offset, offset + length, value, 0, length)) {
                return STATIC_TABLE[i].value();
            }
        }
        return null;
    }
}
