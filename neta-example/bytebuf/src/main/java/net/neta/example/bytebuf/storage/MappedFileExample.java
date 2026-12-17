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
 * 使用内存映射文件暂存数据。一个四字节整数落在两个文件段上，仍可直接读取。
 *
 * <pre>{@code
 * [A B 01 02] [03 04] -> skip AB -> readInt32 -> 0x01020304
 * }</pre>
 */
public class MappedFileExample {
    public static void main(String[] args) throws Exception {
        try (ByteBuf buf = ByteBufAllocator.DEFAULT.swapFileDirect(2, 4)) {
            buf.writeString("AB", StandardCharsets.US_ASCII);
            buf.writeInt32(0x01020304);
            buf.markWriter();

            SwapFileByteBuf swap = (SwapFileByteBuf) buf;
            System.out.printf("直接缓冲=%s  文件模式=%s  段数=%d%n", buf.isDirect(), swap.isFileMode(), swap.getActiveSegmentCount());
            buf.skipReadableBytes(2);
            System.out.printf("跨段整数=0x%08X%n", buf.readInt32());
        }
    }
}
