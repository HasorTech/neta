/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.storage;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;

/**
 * 四字节环形缓冲写满后，读走并提交 AB，原来的两个位置可以继续写 EF。
 *
 * <pre>{@code
 * [A B C D] -> read AB -> markReader -> write EF
 * [E F C D] -> read from C           -> CDEF
 * }</pre>
 */
public class RingBufferExample {
    public static void main(String[] args) throws Exception {
        try (ByteBuf buf = ByteBufAllocator.DEFAULT.ringHeapBuffer(4)) {
            buf.writeString("ABCD", StandardCharsets.US_ASCII);
            buf.markWriter();

            System.out.println("读出=" + buf.readString(2, StandardCharsets.US_ASCII));
            System.out.println("提交前可写=" + buf.writableBytes());
            buf.markReader();
            System.out.println("提交后可写=" + buf.writableBytes());

            buf.writeString("EF", StandardCharsets.US_ASCII);
            buf.markWriter();
            System.out.println("容量=" + buf.capacity() + "，读出=" + buf.readString(4, StandardCharsets.US_ASCII));
        }
    }
}
