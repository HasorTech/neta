/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.io;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;

/**
 * 消息头已读走，调用 toBytes 只取出剩余正文，并推进读指针。
 *
 * <pre>{@code
 * [! A B C] -> skip(1) -> [A B C] -> toBytes -> []
 * }</pre>
 */
public class DrainBytesExample {
    public static void main(String[] args) throws Exception {
        try (ByteBuf buf = ByteBuf.wrap(new byte[] { '!', 'A', 'B', 'C' })) {
            buf.skipReadableBytes(1);
            System.out.println("取出前 reader=" + buf.readerIndex());

            byte[] body = ByteBufUtils.toBytes(buf);
            System.out.println("正文=" + new String(body, StandardCharsets.US_ASCII));
            System.out.println("取出后 reader=" + buf.readerIndex() + "，可读=" + buf.readableBytes());
        }
    }
}
