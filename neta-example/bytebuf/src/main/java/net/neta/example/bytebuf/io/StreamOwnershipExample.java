/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.io;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufInputStream;

/**
 * 需要流在关闭时释放缓冲，就给流单独保留一次引用。原持有者仍负责自己的引用。
 *
 * <pre>{@code
 * buf(1) -> retain(2) -> close input stream(1) -> close buf(0)
 * }</pre>
 */
public class StreamOwnershipExample {
    public static void main(String[] args) throws Exception {
        try (ByteBuf buf = ByteBuf.wrap(new byte[] { 'A', 'B' })) {
            try (ByteBufInputStream in = new ByteBufInputStream(buf.retain(), true)) {
                System.out.println("流读出=" + (char) in.read() + "，引用数=" + buf.refCnt());
            }

            System.out.println("流关闭后引用数=" + buf.refCnt());
            System.out.println("原缓冲继续读=" + (char) buf.readByte());
        }
    }
}
