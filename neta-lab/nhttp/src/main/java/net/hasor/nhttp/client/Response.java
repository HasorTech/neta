/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.client;
import java.net.URI;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.*;
import net.hasor.cobble.CollectionUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.http.FullHttpResponse;
import net.hasor.neta.codec.http.HttpMethod;
import net.hasor.neta.codec.http.HttpStatus;
import net.hasor.neta.codec.http.HttpVersion;

/**
 * Immutable aggregated HTTP response.
 * @author 赵永春 (zyc@hasor.net)
 */
public class Response {
    private static final int DEFAULT_MAX_DECODED_BYTES = 1024 * 1024;

    private final URI                       uri;
    private final long                      streamId;
    private final HttpVersion               version;
    private final HttpStatus                status;
    private final Map<String, List<String>> headers;
    private final byte[]                    bodyBytes;
    private final HttpRangeBody             partialResponse;

    private Response(URI uri, HttpMethod method, FullHttpResponse response, int maxDecodedBytes) {
        Map<String, List<String>> headers = new LinkedHashMap<>();
        response.forEachHeader((name, value, sensitive) -> {
            List<String> values = findHeaderValues(headers, name);
            if (values == null) {
                values = new ArrayList<>();
                headers.put(name, values);
            }
            values.add(value);
        });
        headers.replaceAll((name, values) -> Collections.unmodifiableList(values));

        ByteBuf content = response.content();
        byte[] body = new byte[content.readableBytes()];
        if (body.length > 0) {
            content.getBytes(0, body, 0, body.length);
        }

        this.uri = uri;
        this.streamId = response.streamId();
        this.version = response.protocolVersion();
        this.status = response.status();
        this.headers = headers;
        this.bodyBytes = body;
        this.partialResponse = HttpStatus.PARTIAL_CONTENT.equals(this.status) ? HttpRangeBody.inspect(method, response, body, maxDecodedBytes) : null;
    }

    public static Response of(URI uri, FullHttpResponse response) {
        return of(uri, null, response, DEFAULT_MAX_DECODED_BYTES);
    }

    /** Creates a response snapshot with bounded range inspection and releases the aggregate. */
    public static Response of(URI uri, HttpMethod method, FullHttpResponse response, int maxDecodedBytes) {
        // Copy the readable response before releasing its buffers, including on conversion failure.
        try {
            return new Response(uri, method, response, maxDecodedBytes);
        } finally {
            response.release();
        }
    }

    public URI uri() {
        return this.uri;
    }

    public long streamId() {
        return this.streamId;
    }

    public HttpVersion version() {
        return this.version;
    }

    public HttpStatus status() {
        return this.status;
    }

    public int statusCode() {
        return this.status.code();
    }

    /** Returns the inspected 206 range metadata when available. */
    public HttpRangeBody partialResponse() {
        return this.partialResponse;
    }

    public String reasonPhrase() {
        return this.status.reasonPhrase();
    }

    public String header(String name) {
        List<String> values = findHeaderValues(this.headers, name);
        return CollectionUtils.isEmpty(values) ? null : values.get(0);
    }

    public List<String> headers(String name) {
        List<String> values = findHeaderValues(this.headers, name);
        return values == null ? Collections.emptyList() : Collections.unmodifiableList(values);
    }

    public Map<String, List<String>> allHeaders() {
        return Collections.unmodifiableMap(this.headers);
    }

    public byte[] bodyBytes() {
        return this.bodyBytes;
    }

    public String bodyText() {
        return this.bodyText(StandardCharsets.UTF_8);
    }

    public String bodyText(Charset charset) {
        return new String(this.bodyBytes, charset == null ? StandardCharsets.UTF_8 : charset);
    }

    private static List<String> findHeaderValues(Map<String, List<String>> headers, String name) {
        if (name == null) {
            return null;
        }

        List<String> directValues = headers.get(name);
        if (directValues != null) {
            return directValues;
        }

        for (Map.Entry<String, List<String>> entry : headers.entrySet()) {
            String key = entry.getKey();
            if (key.length() != name.length()) {
                continue;
            }

            int index = 0;
            for (; index < name.length(); index++) {
                char left = key.charAt(index);
                char right = name.charAt(index);
                if (left >= 'A' && left <= 'Z') {
                    left += 'a' - 'A';
                }
                if (right >= 'A' && right <= 'Z') {
                    right += 'a' - 'A';
                }
                if (left != right) {
                    break;
                }
            }
            if (index == name.length()) {
                return entry.getValue();
            }
        }

        return null;
    }
}
