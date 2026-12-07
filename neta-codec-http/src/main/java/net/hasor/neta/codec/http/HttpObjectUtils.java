/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;

/**
 * Creates common HTTP message objects shared across protocol versions.
 * A supplied payload buffer is transferred to the returned object.
 */
public final class HttpObjectUtils {
    private HttpObjectUtils() {
    }

    /** Creates a request start line. */
    public static DefaultHttpRequest newRequest(HttpVersion version, HttpMethod method, String target) {
        return new DefaultHttpRequest(version, method, target);
    }

    /** Copies only the request start line and its metadata. */
    public static DefaultHttpRequest copyRequestLine(HttpRequest source) {
        return new DefaultHttpRequest(source);
    }

    /** Creates a response status line. */
    public static DefaultHttpResponse newResponse(HttpVersion version, HttpStatus status) {
        return new DefaultHttpResponse(version, status);
    }

    /** Copies only the response status line and its metadata. */
    public static DefaultHttpResponse copyResponseLine(HttpResponse source) {
        return new DefaultHttpResponse(source);
    }

    /** Creates a full request with empty headers and content. */
    public static DefaultFullHttpRequest newFullRequest(HttpVersion version, HttpMethod method, String target) {
        return new DefaultFullHttpRequest(version, method, target);
    }

    /** Creates a full request that owns the supplied content. */
    public static DefaultFullHttpRequest newFullRequest(HttpVersion version, HttpMethod method, String target, ByteBuf content) {
        return new DefaultFullHttpRequest(version, method, target, content);
    }

    /** Creates a full response with empty headers and content. */
    public static DefaultFullHttpResponse newFullResponse(HttpVersion version, HttpStatus status) {
        return new DefaultFullHttpResponse(version, status);
    }

    /** Creates a full response that owns the supplied content. */
    public static DefaultFullHttpResponse newFullResponse(HttpVersion version, HttpStatus status, ByteBuf content) {
        return new DefaultFullHttpResponse(version, status, content);
    }

    /** Creates an empty, mutable header block. */
    public static DefaultHttpHeaders newHeaders() {
        return new DefaultHttpHeaders();
    }

    /** Creates an empty, mutable block that terminates the initial headers. */
    public static DefaultLastHttpHeaders newLastHeaders() {
        return new DefaultLastHttpHeaders();
    }

    /** Copies headers into a new block that terminates the initial headers. */
    public static DefaultLastHttpHeaders newLastHeaders(HttpHeaders source) {
        return new DefaultLastHttpHeaders(source);
    }

    /** Creates an empty, mutable trailer block. */
    public static DefaultTrailerHttpHeaders newTrailers() {
        return new DefaultTrailerHttpHeaders();
    }

    /** Creates a nonterminal content chunk that owns the supplied buffer. */
    public static DefaultHttpContent newContent(ByteBuf content) {
        return new DefaultHttpContent(content);
    }

    /** Creates a fresh empty chunk that terminates the message body. */
    public static DefaultLastHttpContent newLastContent() {
        return newLastContent(ByteBuf.EMPTY);
    }

    /** Creates a terminal content chunk that owns the supplied buffer. */
    public static DefaultLastHttpContent newLastContent(ByteBuf content) {
        return new DefaultLastHttpContent(content);
    }

    /** Acquires a pooled wrapper for raw bytes and transfers ownership of the buffer to it. */
    public static DefaultHttpByteBuf wrapBytes(ByteBuf content, long streamId) {
        return DefaultHttpByteBuf.newInstance(content, streamId);
    }

    /**
     * Builds a protocol response generated before a request reaches the application.
     * @param version HTTP version
     * @param status HTTP response status
     * @return response with its content and framing headers
     */
    public static DefaultFullHttpResponse automaticResponse(HttpVersion version, HttpStatus status) {
        boolean unsupportedVersion = HttpStatus.HTTP_VERSION_NOT_SUPPORTED.equals(status);
        ByteBuf content = unsupportedVersion ? ByteBuf.wrap(HttpVersion.HTTP1_UNSUPPORTED_VERSION_DESCRIPTION.getBytes(StandardCharsets.US_ASCII)) : ByteBuf.EMPTY;
        DefaultFullHttpResponse response = newFullResponse(version, status, content);
        if (unsupportedVersion) {
            response.setHeader(HttpHeaderNames.CONTENT_TYPE, HttpHeaderValues.TEXT_PLAIN);
            response.setHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(content.readableBytes()));
        } else if (!status.forbidsResponseBody(null)) {
            response.setHeader(HttpHeaderNames.CONTENT_LENGTH, HttpHeaderValues.ZERO);
        }
        return response;
    }
}
