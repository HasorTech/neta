/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.text;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;

/**
 * 文件名中有多个点，按最后一个点拆分文件名和扩展名。
 *
 * <pre>{@code
 * data.01.csv -> readExpectLast('.') -> data.01 + csv
 * }</pre>
 */
public class LastDelimiterExample {
    public static void main(String[] args) throws Exception {
        try (ByteBuf buf = ByteBuf.wrap("data.01.csv".getBytes(StandardCharsets.US_ASCII))) {
            System.out.println("第一个点=" + buf.expect((byte) '.') + "，最后一个点=" + buf.expectLast((byte) '.'));

            String name = buf.readExpectLast('.', StandardCharsets.US_ASCII);
            String suffix = buf.readString(buf.readableBytes(), StandardCharsets.US_ASCII);
            System.out.println("文件名=" + name + "，扩展名=" + suffix);
        }
    }
}
