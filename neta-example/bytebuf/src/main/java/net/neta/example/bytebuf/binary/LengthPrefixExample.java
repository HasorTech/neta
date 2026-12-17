/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.binary;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;

/**
 * 正文长度事先未知，先预留两字节，写完正文再回填长度。
 *
 * <pre>{@code
 * [.. ..] [A B C] -> setInt16(0, 3) -> [00 03] [A B C]
 * }</pre>
 */
public class LengthPrefixExample {
    public static void main(String[] args) throws Exception {
        try (ByteBuf buf = ByteBufAllocator.DEFAULT.buffer(16)) {
            buf.skipWritableBytes(2);
            int length = buf.writeString("ABC", StandardCharsets.UTF_8);
            System.out.println("回填前 writer=" + buf.writerIndex());

            // set 的偏移量相对于上一次提交的写位置。回填不会推进 writer。
            buf.setInt16(0, (short) length);
            System.out.println("回填后 writer=" + buf.writerIndex());
            buf.markWriter();

            int size = buf.readUInt16();
            System.out.println("长度=" + size + "，正文=" + buf.readString(size, StandardCharsets.UTF_8));
        }
    }
}
