/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.ownership;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;

/**
 * 从同一数组截取 BCD。修改原数组后，切片看到新值，副本保持原值。
 *
 * <pre>{@code
 * ABCDE -> slice(1, 3) -> BCD -> BXD
 *       -> copy(1, 3)  -> BCD -> BCD
 * }</pre>
 */
public class CopyExample {
    public static void main(String[] args) throws Exception {
        byte[] bytes = "ABCDE".getBytes(StandardCharsets.US_ASCII);
        try (ByteBuf source = ByteBuf.wrap(bytes); ByteBuf slice = source.slice(1, 3); ByteBuf copy = source.copy(1, 3)) {
            bytes[2] = 'X';

            System.out.println("切片=" + slice.readString(3, StandardCharsets.US_ASCII));
            System.out.println("副本=" + copy.readString(3, StandardCharsets.US_ASCII));
        }
    }
}
