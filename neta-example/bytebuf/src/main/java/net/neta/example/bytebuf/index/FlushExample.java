/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.index;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;

/**
 * 消费 A 并追加 C，一次 flush 同时提交读写两端的进度。
 *
 * <pre>{@code
 * [A B]           -> read A, write C -> [B] + pending C
 * [B] + pending C -> flush           -> [B C]
 * }</pre>
 */
public class FlushExample {
    public static void main(String[] args) throws Exception {
        try (ByteBuf buf = ByteBufAllocator.DEFAULT.buffer(8)) {
            buf.writeString("AB", StandardCharsets.US_ASCII);
            buf.markWriter();
            System.out.println("取出=" + (char) buf.readByte());
            buf.writeByte((byte) 'C');
            print(buf);

            // 同时执行 markWriter 和 markReader，回退读指针也不会再读到 A。
            buf.flush();
            buf.resetReader();
            print(buf);
        }
    }

    private static void print(ByteBuf buf) {
        System.out.printf("已读未提交=%d  已写未提交=%d  可读内容=%s%n", buf.readBytes(), buf.writtenBytes(), //
                buf.getString(0, buf.readableBytes(), StandardCharsets.US_ASCII));
    }
}
