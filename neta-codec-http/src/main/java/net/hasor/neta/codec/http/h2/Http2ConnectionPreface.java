/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/** The HTTP/2 client connection preface defined by RFC 9113 Section 3.4. */
public final class Http2ConnectionPreface {
    public static final String CLIENT = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

    private static final byte[] BYTES = CLIENT.getBytes(StandardCharsets.US_ASCII);

    static int length() {
        return BYTES.length;
    }

    static byte byteAt(int index) {
        return BYTES[index];
    }

    static boolean matches(byte[] payload, int offset, int length) {
        return Arrays.equals(payload, offset, offset + length, BYTES, 0, BYTES.length);
    }

    static Http2Frame newClientFrame() {
        return new Http2Frame(Http2FrameType.PREFACE, 0, 0, BYTES.clone());
    }

    private Http2ConnectionPreface() {
    }
}
