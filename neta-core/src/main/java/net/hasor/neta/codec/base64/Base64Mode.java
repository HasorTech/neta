/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.base64;
/**
 * Base64 alphabet and line wrapping. All modes encode with {@code =} padding
 * when needed and accept unpadded final groups of two or three characters.
 */
public enum Base64Mode {
    /**
     * Standard Base64 (default). Uses {@code +} and {@code /} without line breaks.
     * Hex bytes {@code FB FF} encode to {@code +/8=}.
     */
    STANDARD,

    /**
     * URL and filename-safe Base64. Uses {@code -} and {@code _} without line breaks.
     * Hex bytes {@code FB FF} encode to {@code -_8=}.
     */
    URL_SAFE,

    /**
     * MIME Base64 for email attachments. Uses {@code +} and {@code /} and separates
     * lines with CRLF after every 76 characters. Decoding ignores spaces, tabs, CR and LF.
     * <p>Encoding 19 copies of {@code ABC} followed by {@code D} produces two lines.</p>
     * <pre>{@code
     * QUJDQUJDQUJDQUJDQUJDQUJDQUJDQUJDQUJDQUJDQUJDQUJDQUJDQUJDQUJDQUJDQUJDQUJDQUJD
     * RA==
     * }</pre>
     */
    MIME
}
