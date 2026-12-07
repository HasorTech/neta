/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.http.headers.HttpFieldSyntax;

/**
 * Thrown when an HTTP request line or status line exceeds the configured maximum length.
 * <p>Corresponds to {@link HttpStatus#REQUEST_URI_TOO_LONG 414 Request-URI Too Long}.</p>
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-02-19
 * @see HttpSizeLimitException
 */
public class HttpInitialLineTooLongException extends HttpSizeLimitException {
    /**
     * Creates an initial-line-too-long exception.
     * @param message exception description
     */
    public HttpInitialLineTooLongException(String message) {
        super(HttpStatus.REQUEST_URI_TOO_LONG, message);
    }

    /**
     * Creates an initial-line-too-long exception.
     * @param message exception description
     * @param limit configured limit
     * @param actual actual size
     */
    public HttpInitialLineTooLongException(String message, long limit, long actual) {
        super(HttpStatus.REQUEST_URI_TOO_LONG, message, limit, actual);
    }

    /**
     * Classifies a request-line overflow using only its available prefix through the first excess byte.
     * The caller still owns both buffers and neither reader index changes.
     */
    public HttpSizeLimitException classifyRequestLine(ByteBuf prefix, ByteBuf input) {
        long limit = this.limit();
        int prefixLength = prefix == null ? 0 : prefix.readableBytes();
        int inputLength = input == null ? 0 : input.readableBytes();
        if (limit < 0 || (long) prefixLength + inputLength <= limit) {
            return this;
        }

        long required = limit + 1;
        int prefixCount = (int) Math.min(prefixLength, required);
        for (int i = 0; i < prefixCount; i++) {
            if (!HttpFieldSyntax.isTokenCharacter(prefix.getUInt8(i))) {
                return this;
            }
        }

        int inputCount = (int) (required - prefixCount);
        for (int i = 0; i < inputCount; i++) {
            if (!HttpFieldSyntax.isTokenCharacter(input.getUInt8(i))) {
                return this;
            }
        }
        return new HttpSizeLimitException(HttpStatus.NOT_IMPLEMENTED, "HTTP request method exceeds the request line limit", limit, required);
    }
}
