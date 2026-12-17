/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.binary;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;

/**
 * 用三个字节保存颜色值。读完颜色后，下一个字节仍是独立的透明度。
 *
 * <pre>{@code
 * [FF 80 20] [7F] -> readUInt24 -> readUInt8
 * }</pre>
 */
public class Int24Example {
    public static void main(String[] args) throws Exception {
        try (ByteBuf buf = ByteBufAllocator.DEFAULT.buffer(4)) {
            buf.writeInt24(0xff8020);
            buf.writeByte((byte) 0x7f);
            buf.markWriter();

            System.out.printf("RGB=#%06X  alpha=%d%n", buf.readUInt24(), buf.readUInt8());
        }
    }
}
