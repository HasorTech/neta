/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.index;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;

/**
 * 丢弃未读的 B 和未提交的 X，再用同一个缓冲处理下一条消息。
 *
 * <pre>{@code
 * [A B] -> read A -> [B] + pending X -> clear -> [] -> C
 * }</pre>
 */
public class ClearExample {
    public static void main(String[] args) throws Exception {
        try (ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(8)) {
            buf.writeString("AB", StandardCharsets.US_ASCII);
            buf.markWriter();
            buf.readByte();
            buf.writeByte((byte) 'X');
            System.out.printf("清理前 可读=%d  待提交=%d%n", buf.readableBytes(), buf.writtenBytes());

            buf.clear();
            System.out.printf("清理后 可读=%d  待提交=%d%n", buf.readableBytes(), buf.writtenBytes());
            buf.writeByte((byte) 'C');
            buf.markWriter();
            System.out.println("下一条=" + (char) buf.readByte());
        }
    }
}
