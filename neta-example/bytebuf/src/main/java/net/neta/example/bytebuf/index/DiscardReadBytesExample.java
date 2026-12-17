/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.index;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;

/**
 * 只读走前两个字节，把未读的 CD 移到开头，腾出连续空间追加 EF。
 *
 * <pre>{@code
 * [A B C D] -> read AB -> [* * C D]
 *           -> discard -> [C D . .]
 *           -> append  -> [C D E F]
 * }</pre>
 */
public class DiscardReadBytesExample {
    public static void main(String[] args) throws Exception {
        try (ByteBuf buf = ByteBufAllocator.DEFAULT.heapBuffer(4)) {
            buf.writeString("ABCD", StandardCharsets.US_ASCII);
            buf.markWriter();
            System.out.println("已读=" + buf.readString(2, StandardCharsets.US_ASCII));

            System.out.println("整理前 reader=" + buf.readerIndex());
            buf.discardReadBytes();
            System.out.println("整理后 reader=" + buf.readerIndex() + "，可写=" + buf.writableBytes());

            buf.writeString("EF", StandardCharsets.US_ASCII);
            buf.markWriter();
            System.out.println("剩余内容=" + buf.readString(buf.readableBytes(), StandardCharsets.US_ASCII));
        }
    }
}
