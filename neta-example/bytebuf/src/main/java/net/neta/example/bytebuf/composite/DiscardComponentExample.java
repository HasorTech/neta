/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.composite;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.bytebuf.CompositeByteBuf;

/**
 * 读完第一段后再整理组合缓冲，观察组件数量和剩余数据。
 *
 * <pre>{@code
 * [AB] [CD] -> read AB -> discardReadBytes -> [CD]
 * }</pre>
 */
public class DiscardComponentExample {
    public static void main(String[] args) throws Exception {
        try (CompositeByteBuf buf = ByteBufUtils.compositeBuffer()) {
            buf.addComponents(ByteBuf.wrap(new byte[] { 'A', 'B' }), ByteBuf.wrap(new byte[] { 'C', 'D' }));
            System.out.println("读出=" + buf.readString(2, StandardCharsets.US_ASCII));
            System.out.println("整理前组件数=" + buf.numComponents());

            buf.discardReadBytes();
            System.out.println("整理后组件数=" + buf.numComponents());
            // decompose 返回组合缓冲持有的组件，此处只借用。
            for (ByteBuf part : buf.decompose()) {
                System.out.println("保留组件=" + part.getString(0, part.readableBytes(), StandardCharsets.US_ASCII));
            }
        }
    }
}
