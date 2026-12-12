/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h3;

import java.nio.charset.StandardCharsets;
import java.util.Objects;

/**
 * 表示 QPACK 字段表中使用的一个字段行（名称-值对），定义见 RFC 9204 第 3 节。
 * <p>
 * 名称和值是不透明的字节串。这里按照 HTTP/2 的约定，用 ISO-8859-1 把每个字节映射为一个字符。
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-12-08
 * @see QpackStaticTable
 * @see QpackDynamicTable
 */
public final class QpackHeaderField {
    private final String name;
    private final String value;
    private final int    size;

    /**
     * 创建一个字段行。
     * @param name 字段名称，必须是小写
     * @param value 字段值
     */
    public QpackHeaderField(String name, String value) {
        this.name = Objects.requireNonNull(name, "name");
        this.value = Objects.requireNonNull(value, "value");
        this.size = octetLength(this.name) + octetLength(this.value) + QpackDynamicTable.ENTRY_OVERHEAD;
    }

    /**
     * 返回字段名称。
     */
    public String name() {
        return this.name;
    }

    /**
     * 返回字段值。
     */
    public String value() {
        return this.value;
    }

    /**
     * 返回该字段行占用的表大小，定义见 RFC 9204 第 3.2.1 节。
     * 大小为名称字节数、值字节数与固定开销 32 之和，按未做 Huffman 编码的长度计算。
     */
    public int size() {
        return this.size;
    }

    @Override
    public boolean equals(Object obj) {
        return obj instanceof QpackHeaderField other && this.name.equals(other.name) && this.value.equals(other.value);
    }

    @Override
    public int hashCode() {
        return 31 * this.name.hashCode() + this.value.hashCode();
    }

    @Override
    public String toString() {
        return this.name + ": " + this.value;
    }

    /** 字符串在线路上的字节数：Latin-1 字符占一个字节，超出 Latin-1 范围的字符按 UTF-8 计。 */
    static int octetLength(String value) {
        for (int i = 0; i < value.length(); i++) {
            if (value.charAt(i) > 0xFF) {
                return value.getBytes(StandardCharsets.UTF_8).length;
            }
        }
        return value.length();
    }

    /** 把字符串转换为线路字节，转换规则与 {@link #octetLength(String)} 一致。 */
    static byte[] octets(String value) {
        for (int i = 0; i < value.length(); i++) {
            if (value.charAt(i) > 0xFF) {
                return value.getBytes(StandardCharsets.UTF_8);
            }
        }
        byte[] data = new byte[value.length()];
        for (int i = 0; i < data.length; i++) {
            data[i] = (byte) value.charAt(i);
        }
        return data;
    }

    /** 把线路字节还原为字符串。 */
    static String text(byte[] data, int offset, int length) {
        return length == 0 ? "" : new String(data, offset, length, StandardCharsets.ISO_8859_1);
    }
}
