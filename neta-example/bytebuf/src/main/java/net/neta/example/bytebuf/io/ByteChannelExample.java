/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.io;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;

/**
 * 通过 ByteChannel 接口写入三个字节。目标 ByteBuffer 一次只容纳两个字节。
 *
 * <pre>{@code
 * [ABC] -> write -> ByteBuf -> read -> [AB]
 *                           -> read -> [C]
 * }</pre>
 */
public class ByteChannelExample {
    public static void main(String[] args) throws Exception {
        ByteBuffer source = ByteBuffer.wrap("ABC".getBytes(StandardCharsets.US_ASCII));
        ByteBuffer target = ByteBuffer.allocate(2);

        try (ByteBuf buf = ByteBufAllocator.DEFAULT.buffer(8)) {
            System.out.println("写入=" + buf.write(source) + "，源位置=" + source.position());
            buf.markWriter();

            while (buf.readableBytes() > 0) {
                target.clear();
                int count = buf.read(target);
                target.flip();
                System.out.println("读出=" + count + "，内容=" + StandardCharsets.US_ASCII.decode(target));
            }
        }
    }
}
