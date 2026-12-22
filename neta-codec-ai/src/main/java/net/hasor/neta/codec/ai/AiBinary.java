/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai;
import net.hasor.neta.codec.base64.Base64Utils;

/** Explicit binary JSON fields such as MCP image data and A2A raw parts. Plain text is never guessed to be binary. */
public final class AiBinary {
    private AiBinary() {
    }

    public static String toBase64(byte[] bytes) {
        return Base64Utils.toBase64(bytes);
    }

    public static byte[] fromBase64(String text) {
        return Base64Utils.fromBase64(text);
    }
}
