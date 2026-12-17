/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.composite;
import java.util.ArrayList;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;

/**
 * 一帧需要四个字节。只统计到达的数据量，不拼接也不消费分片。
 *
 * <pre>{@code
 * [AB] [C]     -> 3 -> wait
 * [AB] [C] [D] -> 4 -> ready
 * }</pre>
 */
public class BatchSizeExample {
    public static void main(String[] args) throws Exception {
        List<ByteBuf> parts = new ArrayList<>();
        try {
            parts.add(ByteBuf.wrap(new byte[] { 'A', 'B' }));
            parts.add(ByteBuf.wrap(new byte[] { 'C' }));
            print(parts);

            parts.add(ByteBuf.wrap(new byte[] { 'D' }));
            print(parts);
        } finally {
            ByteBufUtils.releaseAll(parts);
        }
    }

    private static void print(List<ByteBuf> parts) {
        System.out.printf("总字节数=%d  已够一帧=%s%n", ByteBufUtils.readableBytes(parts), ByteBufUtils.readableBytes(parts, 4));
    }
}
