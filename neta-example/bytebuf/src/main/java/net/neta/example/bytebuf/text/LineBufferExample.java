/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.text;
import net.hasor.neta.bytebuf.ByteBuf;

/**
 * 按行取出二进制字段。行尾的 CRLF 被消费，返回的缓冲只含字段自身。
 *
 * <pre>{@code
 * [01 02 CR LF 03] -> readLineBuffer -> [01 02]
 *                                    -> [03] remains
 * }</pre>
 */
public class LineBufferExample {
    public static void main(String[] args) throws Exception {
        try (ByteBuf buf = ByteBuf.wrap(new byte[] { 1, 2, '\r', '\n', 3 }); ByteBuf line = buf.readLineBuffer()) {
            System.out.println("行内字节数=" + line.readableBytes() + "，字段值=" + line.readUInt16());
            System.out.println("下一字节=" + buf.readUInt8());
        }
    }
}
