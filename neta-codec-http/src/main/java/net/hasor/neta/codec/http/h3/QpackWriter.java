/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h3;

/**
 * QPACK 字节序列的可复用写入缓冲区，覆盖 RFC 9204 第 4.1 节的基础编码。
 * <p>
 * 写入前缀整数时，首字节的高位可以携带标志位。缓冲区按需扩容，通过 {@link #take} 取出结果并复位。
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-12-08
 */
final public class QpackWriter {
    private byte[] buffer = new byte[128];
    private int    length;

    /** 清空已写入的内容。 */
    public void reset() {
        this.length = 0;
    }

    /** 返回已写入的字节数。 */
    public int length() {
        return this.length;
    }

    /** 返回内部缓冲区中从 0 到 {@link #length()} 的内容副本，并复位。 */
    public byte[] take() {
        byte[] result = this.toByteArray();
        this.reset();
        return result;
    }

    /** 返回内部缓冲区中从 0 到 {@link #length()} 的内容副本。 */
    public byte[] toByteArray() {
        byte[] result = new byte[this.length];
        System.arraycopy(this.buffer, 0, result, 0, this.length);
        return result;
    }

    /** 复制内部缓冲区中从 0 到 {@link #length()} 的内容。 */
    public void copyTo(byte[] target, int offset) {
        System.arraycopy(this.buffer, 0, target, offset, this.length);
    }

    /** 把另一段字节追加到尾部。 */
    public void write(byte[] source, int offset, int count) {
        this.ensure(count);
        System.arraycopy(source, offset, this.buffer, this.length, count);
        this.length += count;
    }

    /** 写入一个字节。 */
    public void writeByte(int value) {
        this.ensure(1);
        this.buffer[this.length++] = (byte) value;
    }

    /** 写入一个前缀整数，首字节高位全部为 0。 */
    public void writePrefixed(int prefixBits, long value) {
        this.writePrefixed(prefixBits, value, 0);
    }

    /**
     * 写入一个前缀整数，编码规则与 RFC 7541 第 5.1 节相同。
     * @param prefixBits 首字节中可用于整数的位数
     * @param value 要写入的值，不能为负
     * @param flags 写入首字节高位的标志位，例如表示静态表引用或 Huffman 编码的位
     */
    public void writePrefixed(int prefixBits, long value, int flags) {
        if (value < 0) {
            throw new IllegalArgumentException("Negative QPACK integer: " + value);
        }
        int maxPrefix = (1 << prefixBits) - 1;
        if (value < maxPrefix) {
            this.writeByte(flags | (int) value);
            return;
        }

        this.writeByte(flags | maxPrefix);
        long rest = value - maxPrefix;
        while (rest >= 128) {
            this.writeByte(0x80 | (int) (rest & 0x7F));
            rest >>>= 7;
        }
        this.writeByte((int) rest);
    }

    private void ensure(int extra) {
        if (this.length + extra > this.buffer.length) {
            byte[] grown = new byte[Math.max(this.buffer.length << 1, this.length + extra)];
            System.arraycopy(this.buffer, 0, grown, 0, this.length);
            this.buffer = grown;
        }
    }
}
