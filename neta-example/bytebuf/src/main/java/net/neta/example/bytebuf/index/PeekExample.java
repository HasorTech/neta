/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.index;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;

/**
 * 跳过标志位后，先预览长度，再真正读走它。get 的偏移量从当前读指针开始计算。
 *
 * <pre>{@code
 * [! 3 A B C] -> skip(1)     -> [3 A B C]
 * [3 A B C]   -> getUInt8(0) -> [3 A B C]
 * [3 A B C]   -> readUInt8   -> [A B C]
 * }</pre>
 */
public class PeekExample {
    public static void main(String[] args) throws Exception {
        try (ByteBuf buf = ByteBuf.wrap(new byte[] { '!', 3, 'A', 'B', 'C' })) {
            buf.skipReadableBytes(1);
            System.out.println("预览长度=" + buf.getUInt8(0) + "，reader=" + buf.readerIndex());

            int length = buf.readUInt8();
            System.out.println("读取长度=" + length + "，reader=" + buf.readerIndex());
            System.out.println("正文=" + buf.readString(length, StandardCharsets.US_ASCII));
        }
    }
}
