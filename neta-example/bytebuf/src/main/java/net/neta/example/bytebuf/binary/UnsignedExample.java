/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.binary;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;

/**
 * 最高位为 1 时，按有符号和无符号两种方式读取同一字段。
 *
 * <pre>{@code
 * FF          -> getByte  / readUInt8
 * FF FF       -> getInt16 / readUInt16
 * FF FF FF FF -> getInt32 / readUInt32
 * }</pre>
 */
public class UnsignedExample {
    public static void main(String[] args) throws Exception {
        try (ByteBuf buf = ByteBufAllocator.DEFAULT.buffer(7)) {
            buf.writeByte((byte) 0xff);
            buf.writeInt16((short) 0xffff);
            buf.writeUInt32(0xffff_ffffL);
            buf.markWriter();

            // 先用 get 预览有符号值，再用 read 读取同一字段并移到下一字段。
            System.out.printf(" 8 位  有符号=%d  无符号=%d%n", buf.getByte(0), buf.readUInt8());
            System.out.printf("16 位  有符号=%d  无符号=%d%n", buf.getInt16(0), buf.readUInt16());
            System.out.printf("32 位  有符号=%d  无符号=%d%n", buf.getInt32(0), buf.readUInt32());
        }
    }
}
