/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.io;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufOutputStream;

/**
 * 输出流每累计三个字节自动提交。最后一个字节由调用者主动刷出。
 *
 * <pre>{@code
 * AB -> pending AB
 *  C -> visible ABC
 *  D -> pending D  -> flush -> visible ABCD
 * }</pre>
 */
public class AutoFlushExample {
    public static void main(String[] args) throws Exception {
        try (ByteBuf buf = ByteBufAllocator.DEFAULT.buffer(8); ByteBufOutputStream out = new ByteBufOutputStream(buf, 3)) {
            for (byte value : "ABCD".getBytes(StandardCharsets.US_ASCII)) {
                out.write(value);
                System.out.printf("写入 %c  待提交=%d  可读=%d%n", value, out.writtenBytes(), buf.readableBytes());
            }

            out.flush();
            System.out.println("手动刷新后=" + buf.readString(buf.readableBytes(), StandardCharsets.US_ASCII));
        }
    }
}
