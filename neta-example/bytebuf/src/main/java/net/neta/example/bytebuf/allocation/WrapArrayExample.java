/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.allocation;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;

/**
 * 用现有数组接收写入结果。传入 true 后，数组起初作为可写空间。
 *
 * <pre>{@code
 * byte[3] -> wrap(bytes, true) -> writeString("ABC") -> [A B C]
 * }</pre>
 */
public class WrapArrayExample {
    public static void main(String[] args) throws Exception {
        byte[] bytes = new byte[3];
        try (ByteBuf buf = ByteBuf.wrap(bytes, true)) {
            System.out.println("初始可写=" + buf.writableBytes());
            buf.writeString("ABC", StandardCharsets.US_ASCII);
            buf.markWriter();

            System.out.println("原数组=" + new String(bytes, StandardCharsets.US_ASCII));
            System.out.println("可读字节=" + buf.readableBytes());
        }
    }
}
