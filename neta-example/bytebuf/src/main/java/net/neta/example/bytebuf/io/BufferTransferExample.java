/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.io;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;

/**
 * 将前两个字节传给另一个 ByteBuf，对比 getBuffer 预览和 readBuffer 消费。
 *
 * <pre>{@code
 * ABC -> getBuffer(0, 2) -> AB  source=ABC
 *     -> readBuffer(2)   -> AB  source=C
 * }</pre>
 */
public class BufferTransferExample {
    public static void main(String[] args) throws Exception {
        try (ByteBuf source = ByteBuf.wrap(new byte[] { 'A', 'B', 'C' }); ByteBuf target = ByteBufAllocator.DEFAULT.buffer(4)) {
            source.getBuffer(0, target, 2);
            target.markWriter();
            System.out.println("预览=" + target.readString(2, StandardCharsets.US_ASCII) + "，源剩余=" + source.readableBytes());

            source.readBuffer(target, 2);
            target.markWriter();
            System.out.println("消费=" + target.readString(2, StandardCharsets.US_ASCII) + "，源剩余=" + source.readableBytes());
        }
    }
}
