/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.binary;
import java.nio.ByteOrder;
import net.hasor.neta.bytebuf.ByteBuf;

/**
 * 把同一组字节按两种字节序解读。get 不推进读指针。
 *
 * <pre>{@code
 * [01 02] -> BIG_ENDIAN    -> 0x0102
 *         -> LITTLE_ENDIAN -> 0x0201
 * }</pre>
 */
public class ByteOrderExample {
    public static void main(String[] args) throws Exception {
        try (ByteBuf buf = ByteBuf.wrap(new byte[] { 1, 2 })) {
            buf.order(ByteOrder.BIG_ENDIAN);
            System.out.printf("%s  0x%04x%n", buf.order(), buf.getUInt16(0));

            buf.order(ByteOrder.LITTLE_ENDIAN);
            System.out.printf("%s  0x%04x%n", buf.order(), buf.getUInt16(0));
        }
    }
}
