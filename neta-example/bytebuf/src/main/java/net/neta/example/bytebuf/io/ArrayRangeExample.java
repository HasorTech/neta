/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.io;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;

/**
 * 只把数组中间的三个字节写入缓冲，再读到目标数组的指定位置。
 *
 * <pre>{@code
 * [! A B C !] -> writeBytes(1, 3) -> [A B C]
 * [A B C]     -> readBytes(2, 3)  -> [. . A B C]
 * }</pre>
 */
public class ArrayRangeExample {
    public static void main(String[] args) throws Exception {
        byte[] source = "!ABC!".getBytes(StandardCharsets.US_ASCII);
        byte[] target = ".....".getBytes(StandardCharsets.US_ASCII);

        try (ByteBuf buf = ByteBufAllocator.DEFAULT.buffer(3)) {
            buf.writeBytes(source, 1, 3);
            buf.markWriter();

            int count = buf.readBytes(target, 2, 3);
            System.out.println("读取字节数=" + count + "，目标数组=" + new String(target, StandardCharsets.US_ASCII));
        }
    }
}
