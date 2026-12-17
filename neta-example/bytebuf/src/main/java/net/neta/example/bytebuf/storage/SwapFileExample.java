/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.storage;
import java.io.File;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.SwapFileByteBuf;

/**
 * 内存阈值为四字节。追加第五个字节后观察文件模式，关闭缓冲后检查临时文件。
 *
 * <pre>{@code
 * ABCD -> memory
 *   +E -> file -> read ABCDE -> close -> delete file
 * }</pre>
 */
public class SwapFileExample {
    public static void main(String[] args) throws Exception {
        File file;
        try (ByteBuf buf = ByteBufAllocator.DEFAULT.swapFile(4, 16)) {
            // 普通读写使用 ByteBuf，查看文件状态才需要 SwapFileByteBuf。
            SwapFileByteBuf swap = (SwapFileByteBuf) buf;
            buf.writeString("ABCD", StandardCharsets.US_ASCII);
            buf.markWriter();
            System.out.println("写入 4 字节，文件模式=" + swap.isFileMode());

            buf.writeByte((byte) 'E');
            buf.markWriter();
            System.out.println("写入 5 字节，文件模式=" + swap.isFileMode());
            file = swap.getTempFile();
            System.out.println("文件存在=" + file.exists() + "，读出=" + buf.readString(5, StandardCharsets.US_ASCII));
        }
        System.out.println("关闭后文件存在=" + file.exists());
    }
}
