/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.ownership;
import java.nio.ReadOnlyBufferException;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;

/**
 * 只读视图拒绝写入，读取时会推进原缓冲的读指针。
 *
 * <pre>{@code
 * ABC -> asReadOnly -> write X -> ReadOnlyBufferException
 *                   -> read A  -> BC remains
 * }</pre>
 */
public class ReadOnlyExample {
    public static void main(String[] args) throws Exception {
        try (ByteBuf source = ByteBuf.wrap("ABC".getBytes(StandardCharsets.US_ASCII))) {
            // 视图和原缓冲共用同一份引用，只关闭 source。
            ByteBuf view = source.asReadOnly();
            try {
                view.writeByte((byte) 'X');
            } catch (ReadOnlyBufferException e) {
                System.out.println("写入失败=" + e.getClass().getSimpleName());
            }

            System.out.println("视图读出=" + (char) view.readByte());
            System.out.println("原缓冲剩余=" + source.readString(source.readableBytes(), StandardCharsets.US_ASCII));
        }
    }
}
