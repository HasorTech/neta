/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import net.hasor.neta.codec.http.DefaultHttpHeaders;
import net.hasor.neta.codec.http.HttpHeaderTooLargeException;
import net.hasor.neta.codec.http.HttpObjectUtils;

/**
 * Decodes an HPACK header block into an HTTP/2 header collection.
 * <p>
 * This decoder implements the HPACK decompression flow defined by RFC 7541. It is typically used
 * by the HTTP/2 message-layer decoder to restore the compressed header blocks carried by HEADERS,
 * PUSH_PROMISE, and CONTINUATION into {@link DefaultHttpHeaders} so that later stages can rebuild
 * request headers, response headers, or trailers.
 * <p>
 * A single decode operation internally behaves like an ordered header-block consumption flow:
 * <pre>
 *   compressed header block bytes
 *      -> HpackDecoder
 *      -> [name: value] + [name: value] + ...
 * </pre>
 * Input fragments are interpreted as indexed header fields, literal header fields with or without
 * indexing, never-indexed literal header fields, and dynamic-table size update instructions.
 * <p>
 * Typical usage:
 * <pre>
 *   HpackDecoder decoder = new HpackDecoder(4096, 16384);
 *   DefaultHttpHeaders headers = decoder.decode(data, offset, length);
 * </pre>
 * <p>
 * Pipeline view:
 * <pre>
 *   compressed header block bytes
 *      -> HpackDecoder
 *      -> DefaultHttpHeaders
 * </pre>
 * <p>
 * The decoder also maintains the dynamic-table state and enforces the configured upper bound on the
 * total header-list size.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-02-20
 */
class HpackDecoder {
    private final HpackDynamicTable dynamicTable;
    private       int               maxHeaderTableSize;
    private final int               maxHeaderListSize;
    private       int               requiredTableSizeUpdate = -1;
    // Reusable decoded-result fields to avoid array allocations on the hot path.
    private       int               decodedPos;
    private       int               decodedInt;
    private       String            decodedString;

    /**
     * Creates a new HPACK decoder.
     * @param maxHeaderTableSize the initial maximum capacity of the dynamic table
     * @param maxHeaderListSize the maximum total size allowed for the header list
     */
    public HpackDecoder(int maxHeaderTableSize, int maxHeaderListSize) {
        if (maxHeaderTableSize < 0 || maxHeaderListSize < 0) {
            throw new IllegalArgumentException("HPACK limits must be non-negative");
        }

        this.dynamicTable = new HpackDynamicTable(maxHeaderTableSize);
        this.maxHeaderTableSize = maxHeaderTableSize;
        this.maxHeaderListSize = maxHeaderListSize;
    }

    void release() {
        this.dynamicTable.clear();
        this.decodedString = null;
    }

    /**
     * Decodes a compressed header-block fragment into HTTP headers.
     * @param data the compressed data
     * @param offset the starting offset
     * @param length the data length
     * @return the decoded HTTP header collection
     */
    public DefaultHttpHeaders decode(byte[] data, int offset, int length) {
        return this.decode(data, offset, length, null);
    }

    DefaultHttpHeaders decode(byte[] data, int offset, int length, Http2MessageFields fields) {
        DefaultHttpHeaders headers = fields == null ? HttpObjectUtils.newHeaders() : fields.newHeaderBlock();
        try {
            this.decodeBlock(data, offset, length, fields, headers);
            return headers;
        } catch (RuntimeException | Error failure) {
            headers.release();
            throw failure;
        }
    }

    void discard(byte[] data, int offset, int length) {
        this.decodeBlock(data, offset, length, null, null);
    }

    private void decodeBlock(byte[] data, int offset, int length, Http2MessageFields fields, DefaultHttpHeaders headers) {
        Objects.checkFromIndexSize(offset, length, data.length);
        int end = offset + length;
        int pos = offset;
        long totalSize = 0;
        boolean fieldSeen = false;

        try {
            if (this.requiredTableSizeUpdate >= 0 && (pos == end || (data[pos] & 0xE0) != 0x20)) {
                throw new HpackDecodingException("HPACK: missing dynamic table size update after SETTINGS acknowledgment");
            }

            while (pos < end) {
                int b = data[pos] & 0xFF;
                if ((b & 0xE0) == 0x20) {
                    if (fieldSeen) {
                        throw new HpackDecodingException("HPACK: dynamic table size update after a header field");
                    }

                    decodeInteger(data, pos, end, 5);
                    pos = this.decodedPos;
                    if (this.decodedInt > this.maxHeaderTableSize) {
                        throw new HpackDecodingException("HPACK: dynamic table size exceeds advertised limit");
                    }
                    if (this.requiredTableSizeUpdate >= 0 && this.decodedInt > this.requiredTableSizeUpdate) {
                        throw new HpackDecodingException("HPACK: dynamic table size does not reflect acknowledged reduction");
                    }

                    this.dynamicTable.setMaxSize(this.decodedInt);
                    this.requiredTableSizeUpdate = -1;
                    continue;
                }

                int nameIndex;
                String name;
                String value;
                if ((b & 0x80) != 0) {
                    decodeInteger(data, pos, end, 7);
                    pos = this.decodedPos;
                    if (this.decodedInt == 0) {
                        throw new HpackDecodingException("HPACK: invalid indexed header field index 0");
                    }

                    nameIndex = this.decodedInt;
                    HpackHeaderField entry = getEntry(nameIndex);
                    name = entry.name();
                    value = entry.value();
                } else {
                    // All literal forms share the name/value grammar; only 01xxxxxx indexes.
                    boolean indexed = (b & 0x40) != 0;
                    decodeInteger(data, pos, end, indexed ? 6 : 4);
                    pos = this.decodedPos;
                    nameIndex = this.decodedInt;
                    if (nameIndex > 0) {
                        name = getEntry(nameIndex).name();
                    } else {
                        decodeString(data, pos, end, 0);
                        pos = this.decodedPos;
                        name = this.decodedString;
                    }
                    decodeString(data, pos, end, nameIndex);
                    pos = this.decodedPos;
                    value = this.decodedString;
                    if (indexed) {
                        this.dynamicTable.add(new HpackHeaderField(name, value));
                    }
                }

                fieldSeen = true;
                totalSize += (long) name.length() + value.length() + 32;
                if (totalSize > this.maxHeaderListSize) {
                    throw new HttpHeaderTooLargeException("HPACK: header list size exceeds maximum: " + totalSize + " > " + this.maxHeaderListSize, this.maxHeaderListSize, totalSize);
                }

                if (headers != null) {
                    // Semantic errors must not leave the shared compression dictionary half-decoded.
                    boolean sensitive = (b & 0xf0) == 0x10;
                    if (fields == null || fields.field(name, value, sensitive, nameIndex > 0 && nameIndex <= HpackStaticTable.LENGTH)) {
                        headers.addHeader(name, value, sensitive);
                    }
                }
            }
            if (fields != null) {
                fields.finish();
            }
        } finally {
            this.decodedString = null;
        }
    }

    void setMaxHeaderTableSize(int maxSize) {
        if (maxSize < 0) {
            throw new IllegalArgumentException("HPACK table size must be non-negative");
        }

        if (maxSize < this.dynamicTable.maxSize()) {
            this.requiredTableSizeUpdate = this.requiredTableSizeUpdate < 0 ? maxSize : Math.min(this.requiredTableSizeUpdate, maxSize);
        }
        this.maxHeaderTableSize = maxSize;
    }

    /**
     * Reads an entry from the combined view of the static table and dynamic table.
     */
    private HpackHeaderField getEntry(int index) {
        if (index <= HpackStaticTable.LENGTH) {
            return HpackStaticTable.get(index);
        }

        int dynamicIdx = index - HpackStaticTable.LENGTH - 1;
        return dynamicTable.get(dynamicIdx);
    }

    /**
     * Decodes an HPACK integer representation, see RFC 7541 Section 5.1.
     */
    private void decodeInteger(byte[] data, int pos, int end, int prefixBits) {
        int prefixMask = (1 << prefixBits) - 1;
        long value = data[pos] & prefixMask;
        pos++;

        if (value < prefixMask) {
            this.decodedPos = pos;
            this.decodedInt = (int) value;
            return;
        }

        // Multi-byte integer encoding.
        int shift = 0;
        int b;
        do {
            if (pos >= end) {
                throw new HpackDecodingException("HPACK: truncated integer");
            }

            b = data[pos] & 0xFF;
            pos++;
            value += (long) (b & 0x7F) << shift;
            if (value > Integer.MAX_VALUE || (shift == 28 && (b & 0x80) != 0)) {
                throw new HpackDecodingException("HPACK: integer overflow");
            }

            shift += 7;
        } while ((b & 0x80) != 0);

        this.decodedPos = pos;
        this.decodedInt = (int) value;
    }

    /**
     * Decodes an HPACK string literal, see RFC 7541 Section 5.2.
     */
    private void decodeString(byte[] data, int pos, int end, int nameIndex) {
        if (pos >= end) {
            throw new HpackDecodingException("HPACK: truncated string");
        }

        boolean huffman = (data[pos] & 0x80) != 0;
        decodeInteger(data, pos, end, 7);
        pos = this.decodedPos;
        int strLen = this.decodedInt;

        if (strLen > end - pos) {
            throw new HpackDecodingException("HPACK: string length exceeds available data");
        }

        String value = strLen == 0 ? "" : HpackStaticTable.literalValue(nameIndex, data, pos, strLen, huffman);
        if (value == null) {
            value = huffman ? HpackHuffman.decode(data, pos, strLen) : new String(data, pos, strLen, StandardCharsets.ISO_8859_1);
        }
        pos += strLen;

        this.decodedPos = pos;
        this.decodedString = value;
    }

}
