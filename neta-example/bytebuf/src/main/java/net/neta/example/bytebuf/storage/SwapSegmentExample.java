/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.storage;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.SwapFileByteBuf;

/**
 * 每个文件段存四字节。读完第一段并提交后，只保留还没读完的段。
 *
 * <pre>{@code
 * [ABCD] [EFGH] [IJ] -> read ABCD -> markReader -> [EFGH] [IJ]
 * }</pre>
 */
public class SwapSegmentExample {
    public static void main(String[] args) throws Exception {
        try (ByteBuf buf = ByteBufAllocator.DEFAULT.swapFile(2, 4)) {
            SwapFileByteBuf swap = (SwapFileByteBuf) buf;
            buf.writeString("ABCDEFGHIJ", StandardCharsets.US_ASCII);
            buf.markWriter();
            System.out.println("段数=" + swap.getActiveSegmentCount() + "，起点=" + swap.getAbsoluteBase());

            System.out.println("第一段=" + buf.readString(4, StandardCharsets.US_ASCII));
            buf.markReader();
            System.out.println("段数=" + swap.getActiveSegmentCount() + "，起点=" + swap.getAbsoluteBase());
            System.out.println("剩余=" + buf.readString(buf.readableBytes(), StandardCharsets.US_ASCII));
        }
    }
}
