/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.ownership;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;

/**
 * 切走开头两字节的标识，原缓冲只保留正文。两部分分别关闭。
 *
 * <pre>{@code
 * [IDABC] -> sliceOff(2) -> [ID] + [ABC]
 * }</pre>
 */
public class SliceOffExample {
    public static void main(String[] args) throws Exception {
        try (ByteBuf source = ByteBuf.wrap("IDABC".getBytes(StandardCharsets.US_ASCII)); ByteBuf header = source.sliceOff(2)) {
            System.out.println("标识=" + header.readString(header.readableBytes(), StandardCharsets.US_ASCII));
            System.out.println("原缓冲=" + source.readString(source.readableBytes(), StandardCharsets.US_ASCII));
        }
    }
}
