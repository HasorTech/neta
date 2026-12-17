/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.binary;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;

/**
 * 将采样时间、温度和累计读数按固定宽度写入，再按相同顺序读取。
 *
 * <pre>{@code
 * [time:8] [temperature:4] [total:8] -> one sample
 * }</pre>
 */
public class FixedWidthExample {
    public static void main(String[] args) throws Exception {
        try (ByteBuf buf = ByteBufAllocator.DEFAULT.buffer(20)) {
            buf.writeInt64(1_700_000_000_000L);
            buf.writeFloat32(23.5f);
            buf.writeFloat64(1024.125);
            buf.markWriter();

            System.out.println("记录字节数=" + buf.readableBytes());
            System.out.println("采样时间=" + buf.readInt64());
            System.out.println("温度=" + buf.readFloat32());
            System.out.println("累计读数=" + buf.readFloat64());
        }
    }
}
