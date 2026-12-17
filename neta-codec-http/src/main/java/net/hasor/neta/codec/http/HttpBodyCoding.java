/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import net.hasor.cobble.StringUtils;

/** Content codings supported by the HTTP body pipeline. */
public enum HttpBodyCoding {
    GZIP(HttpHeaderValues.GZIP),
    DEFLATE(HttpHeaderValues.DEFLATE);

    private final String token;

    HttpBodyCoding(String token) {
        this.token = token;
    }

    public String token() {
        return this.token;
    }

    /** Resolves a coding token or returns null for an unsupported coding. */
    public static HttpBodyCoding fromToken(String token) {
        if (StringUtils.equalsAnyIgnoreCase(token, HttpHeaderValues.GZIP, HttpHeaderValues.X_GZIP)) {
            return GZIP;
        }

        if (StringUtils.equalsIgnoreCase(HttpHeaderValues.DEFLATE, token)) {
            return DEFLATE;
        }

        return null;
    }
}
