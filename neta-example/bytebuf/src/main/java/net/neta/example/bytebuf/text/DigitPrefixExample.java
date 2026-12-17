/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.text;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteSet;

/**
 * 用 ByteSet 找出开头连续的数字，遇到第一个单位字符就停止。
 *
 * <pre>{@code
 * 120ms -> matchingPrefix -> 3 -> 120 + ms
 * }</pre>
 */
public class DigitPrefixExample {
    public static void main(String[] args) throws Exception {
        ByteSet digits = new ByteSet(value -> value >= '0' && value <= '9');
        try (ByteBuf buf = ByteBuf.wrap("120ms".getBytes(StandardCharsets.US_ASCII))) {
            int length = digits.matchingPrefix(buf, 0, buf.readableBytes());
            System.out.println("数字字节数=" + length + "，reader=" + buf.readerIndex());

            String number = buf.readString(length, StandardCharsets.US_ASCII);
            String unit = buf.readString(buf.readableBytes(), StandardCharsets.US_ASCII);
            System.out.println("数值=" + number + "，单位=" + unit);
        }
    }
}
