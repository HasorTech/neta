/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.bytebuf.CompositeByteBuf;

public abstract class DefaultHttpResponseTestSupport {
    protected static ByteBuf source(int kind, String text) {
        byte[] bytes = text.getBytes(StandardCharsets.ISO_8859_1);
        if (kind == 1) {
            return ByteBuf.wrap(ByteBuffer.wrap(bytes));
        }
        if (kind == 2) {
            ByteBuf buffer = ByteBufAllocator.DEFAULT.buffer(bytes.length, bytes.length);
            buffer.writeBytes(bytes);
            buffer.markWriter();
            return buffer;
        }
        if (kind == 3) {
            CompositeByteBuf buffer = ByteBufUtils.compositeBuffer(ByteBufAllocator.DEFAULT);
            for (int offset = 0; offset < bytes.length; offset += 7) {
                buffer.addComponent(ByteBuf.wrap(java.util.Arrays.copyOfRange(bytes, offset, Math.min(offset + 7, bytes.length))));
            }

            return buffer;
        }

        return ByteBuf.wrap(bytes);
    }
}
