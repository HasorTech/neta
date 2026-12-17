/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.text;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;

/**
 * 按 UTF-8 写入中文，读取时使用实际写入的字节数。
 *
 * <pre>{@code
 * "A" + U+4E2D -> [41 E4 B8 AD] -> readString(4, UTF_8)
 * }</pre>
 */
public class Utf8LengthExample {
    public static void main(String[] args) throws Exception {
        String text = "A中";
        try (ByteBuf buf = ByteBufAllocator.DEFAULT.buffer(16)) {
            int length = buf.writeString(text, StandardCharsets.UTF_8);
            buf.markWriter();

            System.out.println("字符串长度=" + text.length() + "，字节数=" + length);
            System.out.println("读回=" + buf.readString(length, StandardCharsets.UTF_8));
        }
    }
}
