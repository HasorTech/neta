/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.text;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;

/**
 * 查找双字节分隔符时限制扫描范围。找到后再读取字段并跳过分隔符。
 *
 * <pre>{@code
 * [A B C | | D] -> expect("||", 4) -> -1
 *               -> expect("||", 5) ->  3
 *               -> readExpect      -> ABC
 * }</pre>
 */
public class DelimiterExample {
    public static void main(String[] args) throws Exception {
        byte[] separator = "||".getBytes(StandardCharsets.US_ASCII);
        try (ByteBuf buf = ByteBuf.wrap("ABC||D".getBytes(StandardCharsets.US_ASCII))) {
            System.out.println("扫描 4 字节=" + buf.expect(separator, 4));
            System.out.println("扫描 5 字节=" + buf.expect(separator, 5) + "，reader=" + buf.readerIndex());

            System.out.println("字段=" + buf.readExpect("||", StandardCharsets.US_ASCII));
            System.out.println("剩余=" + buf.readString(buf.readableBytes(), StandardCharsets.US_ASCII));
        }
    }
}
