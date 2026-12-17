/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.io;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufInputStream;
import net.hasor.neta.bytebuf.ByteBufOutputStream;

/**
 * 用 Java 数据流接口写入编号和名称，然后按相同顺序读回。
 *
 * <pre>{@code
 * (7, "neta") -> ByteBufOutputStream -> ByteBuf -> ByteBufInputStream
 * }</pre>
 */
public class DataStreamExample {
    public static void main(String[] args) throws Exception {
        try (ByteBuf buf = ByteBufAllocator.DEFAULT.buffer(64)) {
            try (ByteBufOutputStream out = new ByteBufOutputStream(buf)) {
                out.writeInt(7);
                out.writeUTF("neta");
                out.flush();
            }

            try (ByteBufInputStream in = new ByteBufInputStream(buf)) {
                System.out.println("可读字节=" + in.available());
                System.out.println("编号=" + in.readInt() + "，名称=" + in.readUTF());
            }
        }
    }
}
