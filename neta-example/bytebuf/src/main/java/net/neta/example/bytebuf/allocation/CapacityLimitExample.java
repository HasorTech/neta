/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.allocation;
import java.nio.BufferOverflowException;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;

/**
 * 固定长度的帧最多占四个字节。写满后再写一次，观察缓冲如何拒绝越界写入。
 *
 * <pre>{@code
 * [A B C D] + E -> BufferOverflowException
 * [A B C D]     -> ABCD
 * }</pre>
 */
public class CapacityLimitExample {
    public static void main(String[] args) throws Exception {
        try (ByteBuf buf = ByteBufAllocator.DEFAULT.buffer(4)) {
            buf.writeString("ABCD", StandardCharsets.US_ASCII);
            buf.markWriter();
            System.out.println("剩余可写=" + buf.writableBytes());

            try {
                buf.writeByte((byte) 'E');
            } catch (BufferOverflowException e) {
                System.out.println("追加失败=" + e.getClass().getSimpleName());
            }
            System.out.println("原有内容=" + buf.readString(buf.readableBytes(), StandardCharsets.US_ASCII));
        }
    }
}
