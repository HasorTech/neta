/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.io;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;

/**
 * 只包装 NIO 缓冲的剩余区域，用 slice 把起始位置对齐到零。
 *
 * <pre>{@code
 * [! A B C] -> position(1) -> slice -> wrap -> ABC
 * }</pre>
 */
public class WrapByteBufferExample {
    public static void main(String[] args) throws Exception {
        ByteBuffer nio = ByteBuffer.wrap("!ABC".getBytes(StandardCharsets.US_ASCII));
        nio.position(1);
        try (ByteBuf buf = ByteBuf.wrap(nio.slice())) {
            System.out.println("读出=" + buf.readString(buf.readableBytes(), StandardCharsets.US_ASCII));
            System.out.println("原 ByteBuffer 位置=" + nio.position());
        }
    }
}
