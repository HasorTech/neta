/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.index;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;

/**
 * 写错了末尾字段，用 resetWriter 撤销上次提交之后的内容。
 *
 * <pre>{@code
 * A -> markWriter -> write X -> resetWriter -> write B -> markWriter -> AB
 * }</pre>
 */
public class WriterRollbackExample {
    public static void main(String[] args) throws Exception {
        try (ByteBuf buf = ByteBufAllocator.DEFAULT.buffer(8)) {
            buf.writeByte((byte) 'A');
            buf.markWriter();

            buf.writeByte((byte) 'X');
            System.out.println("回退前 writer=" + buf.writerIndex());
            buf.resetWriter();
            System.out.println("回退后 writer=" + buf.writerIndex());

            buf.writeByte((byte) 'B');
            buf.markWriter();
            System.out.println("结果=" + buf.readString(buf.readableBytes(), StandardCharsets.US_ASCII));
        }
    }
}
