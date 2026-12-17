/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.index;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;

/**
 * 首字节表示正文长度。正文还差一个字节时回退读指针，补齐后重新读取。
 *
 * <pre>{@code
 * [3 A B]   -> resetReader -> wait
 * [3 A B C] -> readString  -> ABC
 * }</pre>
 */
public class ReaderIndexExample {
    public static void main(String[] args) throws Exception {
        try (ByteBuf buf = ByteBufAllocator.DEFAULT.buffer(8)) {
            buf.writeByte((byte) 3);
            buf.writeString("AB", StandardCharsets.UTF_8);
            buf.markWriter();
            readFrame(buf);

            buf.writeByte((byte) 'C');
            buf.markWriter();
            readFrame(buf);
        }
    }

    private static void readFrame(ByteBuf buf) {
        buf.markReader();
        int length = buf.readUInt8();
        if (buf.readableBytes() < length) {
            // 连同长度字段一起留给下一轮解析。
            buf.resetReader();
            System.out.println("等待正文，reader=" + buf.readerIndex());
            return;
        }

        System.out.println("正文=" + buf.readString(length, StandardCharsets.UTF_8));
    }
}
