/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.util.Locale;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.http.HttpHeaders;

/**
 * Encodes HTTP/2 header fields into an HPACK header block.
 * <p>
 * This encoder implements the HPACK compression format defined by RFC 7541. It is typically used
 * by the HTTP/2 message-layer encoder to compress {@link HttpHeaders} or header fields written one
 * by one into a binary header block for later encapsulation in HEADERS, PUSH_PROMISE, and related
 * frames.
 * <p>
 * A single encode operation internally behaves like an ordered header-field flow:
 * <pre>
 *   [name: value] -> [name: value] -> ... -> HPACK header block
 * </pre>
 * Each header field is encoded as an indexed header field, a literal header field with incremental
 * indexing, or a literal header field without indexing, depending on the static table, dynamic
 * table, and current indexing strategy.
 * <p>
 * Typical usage:
 * <pre>
 *   HpackEncoder encoder = new HpackEncoder(4096);
 *   byte[] headerBlock = encoder.encode(headers);
 * </pre>
 * <p>
 * Pipeline view:
 * <pre>
 *   HttpHeaders / header fields
 *      -> HpackEncoder
 *      -> compressed header block bytes
 * </pre>
 * <p>
 * To reduce allocation cost on the hot path, this implementation uses a reusable internal byte
 * buffer instead of {@code ByteArrayOutputStream}.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-02-20
 */
class HpackEncoder {
    private static final byte[]            EMPTY_BUFFER     = new byte[0];
    private final        HpackDynamicTable dynamicTable;
    private final        boolean           useIndexing;
    // Reusable encoding buffer that avoids the synchronization cost of ByteArrayOutputStream.
    private              byte[]            buf              = new byte[256];
    private              int               pos;
    private              int               pendingTableSize = -1;

    /**
     * Creates a new HPACK encoder.
     * @param maxHeaderTableSize the initial maximum capacity of the dynamic table
     * @param useIndexing whether incremental indexing is enabled for new entries
     */
    public HpackEncoder(int maxHeaderTableSize, boolean useIndexing) {
        if (maxHeaderTableSize < 0) {
            throw new IllegalArgumentException("HPACK table size must be non-negative");
        }

        this.dynamicTable = new HpackDynamicTable(maxHeaderTableSize);
        this.useIndexing = useIndexing;
        if (maxHeaderTableSize != 4096) {
            this.pendingTableSize = maxHeaderTableSize;
        }
    }

    /**
     * Creates an HPACK encoder with indexing enabled.
     * @param maxHeaderTableSize the initial maximum capacity of the dynamic table
     */
    public HpackEncoder(int maxHeaderTableSize) {
        this(maxHeaderTableSize, true);
    }

    void release() {
        this.dynamicTable.clear();
        this.buf = EMPTY_BUFFER;
        this.pos = 0;
        this.pendingTableSize = -1;
    }

    /**
     * Encodes HTTP headers into a compressed HPACK header block.
     * @param headers the HTTP headers to encode
     * @return the compressed header-block bytes
     */
    public byte[] encode(HttpHeaders headers) {
        this.beginEncode();

        headers.forEachHeader((name, value, sensitive) -> encodeHeader(StringUtils.lowerCase(name, Locale.ROOT), value, sensitive));

        byte[] result = new byte[pos];
        System.arraycopy(buf, 0, result, 0, pos);
        return result;
    }

    /**
     * Encodes HTTP headers directly into a {@link ByteBuf}, avoiding the intermediate byte[] allocation of {@link #encode(HttpHeaders)}.
     * @param headers the HTTP headers to encode
     * @param dst the target ByteBuf
     * @return the number of bytes actually written
     */
    public int encodeTo(HttpHeaders headers, ByteBuf dst) {
        this.beginEncode();

        headers.forEachHeader((name, value, sensitive) -> encodeHeader(StringUtils.lowerCase(name, Locale.ROOT), value, sensitive));

        dst.writeBytes(buf, 0, pos);
        return pos;
    }

    /**
     * Starts a direct encoding session.
     * Header fields are written one by one through {@link #encodeHeaderDirect(String, String)}, and
     * the result is then read through {@link #encodedBuffer()} and {@link #encodedLength()}.
     * <p>
     * This avoids creating an intermediate {@link HttpHeaders} object and also avoids the byte[]
     * copy performed by {@link #encode(HttpHeaders)}.
     */
    public void beginEncode() {
        pos = 0;
        if (this.pendingTableSize >= 0) {
            int size = this.dynamicTable.maxSize();
            if (this.pendingTableSize < size) {
                this.encodeInteger(this.pendingTableSize, 5, 0x20);
            }
            this.encodeInteger(size, 5, 0x20);
            this.pendingTableSize = -1;
        }
    }

    /**
     * Encodes a single header field directly into the internal buffer.
     * This must be called after {@link #beginEncode()} and before reading {@link #encodedLength()}.
     * @param name the header name, which must be lowercase in HTTP/2
     * @param value the header value
     */
    public void encodeHeaderDirect(String name, String value) {
        encodeHeader(name, value, false);
    }

    void encodeHeaderDirect(String name, String value, boolean sensitive) {
        encodeHeader(name, value, sensitive);
    }

    /**
     * Returns the number of bytes written since {@link #beginEncode()}.
     * @return the number of encoded bytes
     */
    public int encodedLength() {
        return pos;
    }

    /**
     * Returns a reference to the internal encoding buffer.
     * Its valid content range is from 0 to {@link #encodedLength()} - 1, and the reference remains
     * valid only until the next encoding operation.
     * @return the internal byte buffer
     */
    public byte[] encodedBuffer() {
        return buf;
    }

    private void ensureCapacity(int needed) {
        if (pos + needed > buf.length) {
            byte[] newBuf = new byte[Math.max(buf.length << 1, pos + needed)];
            System.arraycopy(buf, 0, newBuf, 0, pos);
            buf = newBuf;
        }
    }

    private void writeByte(int b) {
        ensureCapacity(1);
        buf[pos++] = (byte) b;
    }

    private void writeBytes(byte[] data, int off, int len) {
        ensureCapacity(len);
        System.arraycopy(data, off, buf, pos, len);
        pos += len;
    }

    private void encodeHeader(String name, String value, boolean sensitive) {
        if (sensitive) {
            int nameIndex = HpackStaticTable.findName(name);
            if (nameIndex <= 0) {
                for (int i = 0; i < dynamicTable.length(); i++) {
                    if (StringUtils.equals(dynamicTable.get(i).name(), name)) {
                        nameIndex = HpackStaticTable.LENGTH + i + 1;
                        break;
                    }
                }
            }
            encodeInteger(Math.max(0, nameIndex), 4, 0x10);
            if (nameIndex <= 0) {
                encodeString(name);
            }
            encodeString(value);
            return;
        }

        // Try exact match in static table
        int nameIdx = HpackStaticTable.findName(name);
        int staticIdx = HpackStaticTable.findNameValue(nameIdx, value);
        if (staticIdx > 0) {
            // Indexed header field, see Section 6.1.
            encodeInteger(staticIdx, 7, 0x80);
            return;
        }

        // Try matching in the dynamic table. An exact name+value match beats a static name
        // reference, and it must be found even when the name itself exists in the static table.
        int dynamicExact = -1;
        int dynamicName = -1;
        for (int i = 0; i < dynamicTable.length(); i++) {
            HpackHeaderField entry = dynamicTable.get(i);
            if (StringUtils.equals(entry.name(), name)) {
                int idx = HpackStaticTable.LENGTH + i + 1;
                if (dynamicExact < 0 && StringUtils.equals(entry.value(), value)) {
                    // Found an exact match in the dynamic table.
                    encodeInteger(idx, 7, 0x80);
                    return;
                }

                if (dynamicName < 0) {
                    dynamicName = idx;
                }
            }
        }

        if (dynamicName > 0) {
            nameIdx = dynamicName;
        }

        if (useIndexing) {
            // Literal header field with incremental indexing, see Section 6.2.1.
            if (nameIdx > 0) {
                encodeInteger(nameIdx, 6, 0x40);
            } else {
                writeByte(0x40); // Name index is 0.
                encodeString(name);
            }

            encodeString(value);
            dynamicTable.add(new HpackHeaderField(name, value));
        } else {
            // Literal header field without indexing, see Section 6.2.2.
            if (nameIdx > 0) {
                encodeInteger(nameIdx, 4, 0x00);
            } else {
                writeByte(0x00); // Name index is 0.
                encodeString(name);
            }
            encodeString(value);
        }
    }

    /**
     * Encodes an HPACK integer representation, see RFC 7541 Section 5.1.
     * @param value the integer value
     * @param prefixBits the number of prefix bits
     * @param prefix the prefix byte pattern
     */
    private void encodeInteger(int value, int prefixBits, int prefix) {
        int prefixMask = (1 << prefixBits) - 1;

        if (value < prefixMask) {
            writeByte(prefix | value);
        } else {
            writeByte(prefix | prefixMask);
            value -= prefixMask;
            while (value >= 128) {
                writeByte((value & 0x7F) | 0x80);
                value >>>= 7;
            }
            writeByte(value);
        }
    }

    /**
     * Encodes an HPACK string literal, see RFC 7541 Section 5.2.
     * For simplicity, this implementation uses raw encoding instead of Huffman encoding.
     * String bytes are written directly into the internal buffer to avoid the intermediate byte[]
     * allocation caused by calling String.getBytes().
     * @param s the string to encode
     */
    private void encodeString(String s) {
        int len = s.length();
        // RFC 7541 Section 6.2.3: Huffman-code the string when the encoded form is smaller.
        byte[] huffman = HpackHuffman.encode(s);
        if (huffman.length < len) {
            encodeInteger(huffman.length, 7, 0x80);
            ensureCapacity(huffman.length);
            System.arraycopy(huffman, 0, buf, pos, huffman.length);
            pos += huffman.length;
            return;
        }

        // Raw string encoding with H=0.
        encodeInteger(len, 7, 0x00);
        ensureCapacity(len);
        // Write ISO-8859-1 bytes directly to avoid the extra allocation from s.getBytes().
        for (int i = 0; i < len; i++) {
            buf[pos++] = (byte) s.charAt(i);
        }
    }

    /**
     * Updates the maximum dynamic-table capacity.
     * @param maxSize the new capacity
     */
    public void setMaxHeaderTableSize(int maxSize) {
        if (maxSize == this.dynamicTable.maxSize()) {
            return;
        }

        dynamicTable.setMaxSize(maxSize);
        this.pendingTableSize = this.pendingTableSize < 0 ? maxSize : Math.min(this.pendingTableSize, maxSize);
    }
}
