/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.ownership;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;

/**
 * 截取中间三个字节。释放原缓冲后，切片仍持有自己所需的存储。
 *
 * <pre>{@code
 * ABCDE -> slice(1, 3) -> close source -> BCD
 * }</pre>
 */
public class SliceExample {
    public static void main(String[] args) throws Exception {
        ByteBuf slice;
        try (ByteBuf source = ByteBufAllocator.DEFAULT.heapBuffer(5)) {
            source.writeString("ABCDE", StandardCharsets.UTF_8);
            source.markWriter();

            System.out.println("切片前原缓冲引用数=" + source.refCnt());
            slice = source.slice(1, 3);
            System.out.println("切片后原缓冲 reader=" + source.readerIndex() + "，引用数=" + source.refCnt());
        }

        try (slice) {
            System.out.println("切片=" + slice.readString(slice.readableBytes(), StandardCharsets.UTF_8));
        }
    }
}
