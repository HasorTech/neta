/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.text;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;

/**
 * 不构造字符串，直接在缓冲中忽略 ASCII 大小写匹配命令名。
 *
 * <pre>{@code
 * pInG -> PING -> true
 *      -> PONG -> false
 * }</pre>
 */
public class AsciiMatchExample {
    public static void main(String[] args) throws Exception {
        try (ByteBuf buf = ByteBuf.wrap("pInG".getBytes(StandardCharsets.US_ASCII))) {
            System.out.println("匹配 PING=" + ByteBufUtils.equalsAsciiIgnoreCase(buf, 0, "PING"));
            System.out.println("匹配 PONG=" + ByteBufUtils.equalsAsciiIgnoreCase(buf, 0, "PONG"));
            System.out.println("剩余字节=" + buf.readableBytes());
        }
    }
}
