/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.composite;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.bytebuf.CompositeByteBuf;

/**
 * 一个整数跨两个缓冲区存放，组合后一次读出。
 *
 * <pre>{@code
 * [00 00] + [00 2A] -> composite -> readInt32 -> 42
 * }</pre>
 */
public class CompositeExample {
    public static void main(String[] args) throws Exception {
        try (CompositeByteBuf buf = ByteBufUtils.compositeBuffer()) {
            // 添加后两个组件都由组合缓冲区负责释放。
            buf.addComponent(ByteBuf.wrap(new byte[] { 0, 0 }));
            buf.addComponent(ByteBuf.wrap(new byte[] { 0, 42 }));
            System.out.println("可读字节=" + buf.readableBytes() + "，整数=" + buf.readInt32());
        }
    }
}
