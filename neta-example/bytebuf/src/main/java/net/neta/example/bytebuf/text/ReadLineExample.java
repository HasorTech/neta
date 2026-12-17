/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.text;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;

/**
 * 第一批只有 CR，下一批才收到 LF。完整行到达前，读指针保持原位。
 *
 * <pre>{@code
 * [A CR]          -> readLine -> null
 * [A CR LF B LF]  -> readLine -> A
 * [B LF]          -> readLine -> B
 * }</pre>
 */
public class ReadLineExample {
    public static void main(String[] args) throws Exception {
        try (ByteBuf buf = ByteBufAllocator.DEFAULT.buffer(16)) {
            buf.writeString("A\r", StandardCharsets.UTF_8);
            buf.markWriter();
            System.out.println("第一次读取=" + buf.readLine(StandardCharsets.UTF_8) + "，reader=" + buf.readerIndex());

            buf.writeString("\nB\n", StandardCharsets.UTF_8);
            buf.markWriter();
            while (buf.hasLine()) {
                System.out.println("行长度=" + buf.expectLine() + "，内容=" + buf.readLine(StandardCharsets.UTF_8));
            }
        }
    }
}
