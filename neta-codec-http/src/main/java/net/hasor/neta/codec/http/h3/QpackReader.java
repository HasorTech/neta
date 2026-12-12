/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h3;

/**
 * QPACK 字节序列的顺序读取游标，覆盖 RFC 9204 第 4.1 节的基础编码。
 * <p>
 * 游标本身不持有数组，每次 {@link #reset} 指向一段数据。读取越界时抛出 {@link Truncated}，
 * 调用方据此判断指令尚未接收完整；整数超出 62 位时抛出 {@link QpackDecodingException}。
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-12-08
 */
final public class QpackReader {
    /** 数据在当前读取位置之前结束。该实例不填充栈轨迹。 */
    public static final class Truncated extends RuntimeException {
        private static final long      serialVersionUID = 1L;
        static final         Truncated INSTANCE         = new Truncated();

        private Truncated() {
            super("truncated", null, false, false);
        }
    }

    /** QPACK 实现必须能解码 62 位以内的前缀整数。 */
    private static final long MAX_VALUE = (1L << 62) - 1;

    private byte[]  data;
    private int     pos;
    private int     limit;
    /** 字符串长度的上限，超过它的声明长度不可能是合法数据。 */
    private int     maxLength = Integer.MAX_VALUE;
    /** 为 {@code true} 时，尚未到齐的数据抛出 {@link Truncated} 而不是解码错误。 */
    private boolean incremental;
    /** 最近一次读取字符串字面量头部时得到的 Huffman 标志。 */
    private boolean huffman;

    /** 设置字符串长度的上限。 */
    public void setMaxLength(int maxLength) {
        this.maxLength = maxLength;
    }

    /**
     * 设置增量模式。encoder stream 和 decoder stream 没有帧边界，
     * 一条指令可能分多次到达，此时数据不完整不是错误。
     */
    public void setIncremental(boolean incremental) {
        this.incremental = incremental;
    }

    public void reset(byte[] data, int offset, int limit) {
        this.data = data;
        this.pos = offset;
        this.limit = limit;
    }

    /** 返回当前读取位置。 */
    public int position() {
        return this.pos;
    }

    /** 设置当前读取位置，只能回退到已经读过的范围内。 */
    public void position(int position) {
        this.pos = position;
    }

    /** 返回剩余未读字节数。 */
    public int remaining() {
        return this.limit - this.pos;
    }

    /** 返回当前位置的字节但不前进；没有数据时抛出 {@link Truncated}。 */
    public int peek() {
        if (this.pos >= this.limit) {
            throw Truncated.INSTANCE;
        }
        return this.data[this.pos] & 0xFF;
    }

    /** 读取一个字节并前进。 */
    public int readByte() {
        int value = this.peek();
        this.pos++;
        return value;
    }

    /** 从当前位置读取一个前缀整数并前进，编码规则与 RFC 7541 第 5.1 节相同。 */
    public long readPrefixed(int prefixBits) {
        return this.readPrefixed(this.pos, prefixBits);
    }

    /**
     * 读取一个前缀整数。首字节位于 {@code offset}，它的高位可能属于前一个字段，
     * 因此游标前进到 {@code offset + 1} 之后才继续读取后续字节。
     * @param offset 首字节的偏移
     * @param prefixBits 首字节中可用于整数的位数
     * @return 解码后的值
     */
    public long readPrefixed(int offset, int prefixBits) {
        if (offset >= this.limit) {
            throw Truncated.INSTANCE;
        }
        int mask = (1 << prefixBits) - 1;
        long value = this.data[offset] & mask;
        int next = offset + 1;
        if (value != mask) {
            this.pos = next;
            return value;
        }

        int shift = 0;
        while (true) {
            if (next >= this.limit) {
                throw Truncated.INSTANCE;
            }
            int b = this.data[next++] & 0xFF;
            long part = b & 0x7F;
            if (shift >= 62 || part > (MAX_VALUE - value) >>> shift) {
                throw new QpackDecodingException("QPACK: prefixed integer exceeds 62 bits");
            }
            value += part << shift;
            if ((b & 0x80) == 0) {
                this.pos = next;
                return value;
            }
            shift += 7;
        }
    }

    /**
     * 读取 N 位前缀字符串字面量的长度，见 RFC 9204 第 4.1.2 节。
     * 首字节的高 {@code 8 - n} 位属于前一个字段，第 {@code n - 1} 位是 Huffman 标志，其余位是长度前缀。
     * @param n 前缀位数，取值 2 到 8
     * @return 字符串编码后的字节数
     */
    public int readStringHeader(int n) {
        this.huffman = (this.peek() & (1 << (n - 1))) != 0;
        return this.checkLength(this.readPrefixed(n - 1));
    }

    /** 读取 8 位前缀字符串字面量的长度，Huffman 标志是首字节的最高位。 */
    public int readStringLength() {
        this.huffman = (this.peek() & 0x80) != 0;
        return this.checkLength(this.readPrefixed(7));
    }

    /** 读取 8 位前缀的字符串字面量并返回解码后的文本。 */
    public String readString() {
        return this.readStringBytes(this.readStringLength());
    }

    /** 读取 {@code length} 个字符串字节，按最近读到的 Huffman 标志解码为文本。 */
    public String readStringBytes(int length) {
        if (length > this.remaining()) {
            if (this.incremental) {
                throw Truncated.INSTANCE;
            }
            throw new QpackDecodingException("QPACK: string length exceeds available data");
        }
        String value = this.huffman ? QpackHuffman.text(this.data, this.pos, length) : QpackHeaderField.text(this.data, this.pos, length);
        this.pos += length;
        return value;
    }

    private int checkLength(long length) {
        if (length > this.maxLength) {
            throw new QpackDecodingException("QPACK: string length exceeds the limit " + this.maxLength + ": " + length);
        }
        return (int) length;
    }
}
