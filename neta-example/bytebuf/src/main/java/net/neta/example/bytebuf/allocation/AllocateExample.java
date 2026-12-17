/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.allocation;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;

/**
 * 比较堆内、堆外和已有数组，观察初始可读字节数。
 *
 * <pre>{@code
 * heap(8)   -> empty
 * direct(8) -> empty
 * wrap(ABC) -> ABC
 * }</pre>
 */
public class AllocateExample {
    public static void main(String[] args) throws Exception {
        ByteBufAllocator allocator = ByteBufAllocator.DEFAULT;
        try (ByteBuf heap = allocator.heapBuffer(8);    //
             ByteBuf direct = allocator.directBuffer(8);//
             ByteBuf wrapped = ByteBuf.wrap("ABC".getBytes(StandardCharsets.UTF_8))) {
            print("heap", heap);
            print("direct", direct);
            print("wrap", wrapped);
        }
    }

    private static void print(String name, ByteBuf buf) {
        System.out.printf("%-6s direct=%-5s capacity=%d readable=%d%n", name, buf.isDirect(), buf.capacity(), buf.readableBytes());
    }
}
