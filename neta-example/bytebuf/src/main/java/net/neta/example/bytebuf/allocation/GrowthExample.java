/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.allocation;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;

/**
 * 写入超过初始容量的数据，比较当前容量和距离写入上限还剩多少字节。
 *
 * <pre>{@code
 * heap(64, 1024) -> write 512 bytes -> markWriter -> read 512 bytes
 * }</pre>
 */
public class GrowthExample {
    public static void main(String[] args) throws Exception {
        try (ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(64, 1024)) {
            print(buf);
            buf.writeBytes(new byte[512]);
            buf.markWriter();
            print(buf);

            System.out.println("实际读出=" + buf.readBytes(new byte[512]));
        }
    }

    private static void print(ByteBuf buf) {
        System.out.printf("容量=%d  可读=%d  还能写入=%d%n", buf.capacity(), buf.readableBytes(), buf.writableBytes());
    }
}
