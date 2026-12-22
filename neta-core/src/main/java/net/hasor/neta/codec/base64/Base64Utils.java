/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.base64;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.data.ProtoQueue;

/** One-shot conversion using the standard Base64 pipeline. */
public final class Base64Utils {
    private Base64Utils() {
    }

    public static String toBase64(byte[] bytes) {
        return new String(convert(bytes, true), StandardCharsets.US_ASCII);
    }

    public static byte[] fromBase64(String text) {
        return convert(text.getBytes(StandardCharsets.US_ASCII), false);
    }

    private static byte[] convert(byte[] data, boolean encode) {
        var input = new ProtoQueue<ByteBuf>(1);
        var output = new ProtoQueue<ByteBuf>(1);
        var result = new ByteArrayOutputStream();
        var codec = new Base64Duplex();
        input.offerMessage(ByteBuf.last(ByteBuf.wrap(data)));
        try {
            while (input.hasMore()) {
                codec.onMessage(null, !encode, input, output, input, output);
                if (output.hasMore()) {
                    ByteBuf chunk = output.peekMessage();
                    byte[] block = new byte[chunk.readableBytes()];
                    chunk.readBytes(block);
                    result.writeBytes(block);
                    output.skipMessage(1);
                }
            }
            return result.toByteArray();
        } finally {
            input.clearAndRelease();
            output.clearAndRelease();
        }
    }
}
