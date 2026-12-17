/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.index;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;

/**
 * 写入一个整数，观察 markWriter 如何让刚写入的四个字节变得可读。
 *
 * <pre>{@code
 * 42 -> writeInt32 -> markWriter -> readInt32 -> 42
 * }</pre>
 */
public class ReadWriteExample {
    public static void main(String[] args) throws Exception {
        try (ByteBuf buf = ByteBufAllocator.DEFAULT.buffer(8)) {
            buf.writeInt32(42);
            print("写入后", buf);

            buf.markWriter();
            print("提交后", buf);

            System.out.println("读出整数=" + buf.readInt32());
            print("读取后", buf);
        }
    }

    private static void print(String step, ByteBuf buf) {
        System.out.printf("%s  reader=%d  writer=%d  已写未提交=%d  可读=%d%n",//
                step, buf.readerIndex(), buf.writerIndex(), buf.writtenBytes(), buf.readableBytes());
    }
}
