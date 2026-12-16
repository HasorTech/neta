/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.util.Set;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.data.ProtoRcvQueueView;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.headers.HttpContentRange;

/** Per-stream encoder cursor; queued objects still consume their source queue's capacity. */
final class Http2OutboundStream {
    private enum HeadersPhase {
        AWAITING,
        INFORMATIONAL,
        FINAL
    }

    final Http2Stream stream;
    ProtoRcvQueueView<HttpObject> input;
    final String queueKey;
    String             method;
    String             path;
    String             scheme;
    String             statusCode;
    boolean            methodSensitive;
    boolean            pathSensitive;
    boolean            schemeSensitive;
    boolean            statusSensitive;
    boolean            http1Message;
    boolean            trailersSent;
    DefaultHttpHeaders pendingHeaders;
    Set<String>        connectionFields = Set.of();
    private HeadersPhase headersPhase = HeadersPhase.AWAITING;
    boolean tunnel;
    boolean handshakePending;
    private boolean bodyForbidden;
    private boolean trailersForbidden;
    private boolean traceRequest;
    private boolean optionsWithoutContentType;
    private long    singletonFields;
    private boolean contentValidated;
    private boolean expectContinue;
    private long    contentLength = -1;
    private long    sentContentLength;
    boolean canceled;
    int     phase;
    private int bodyOffset;

    Http2OutboundStream(Http2Stream stream, String queueKey, ProtoRcvQueueView<HttpObject> input) {
        this.stream = stream;
        this.queueKey = queueKey;
        this.input = input;
    }

    boolean hasStartLine() {
        return this.method != null || this.statusCode != null;
    }

    boolean isInformational() {
        return this.headersPhase == HeadersPhase.INFORMATIONAL;
    }

    void finishInformational() {
        if (this.isInformational()) {
            this.headersPhase = HeadersPhase.AWAITING;
        }
    }

    void requireStart() {
        if (this.hasStartLine() || this.headersPhase == HeadersPhase.FINAL || !this.stream.canSendData()) {
            throw error("unexpected request/response start-line");
        }
        this.finishInformational();
    }

    void stageRequest(HttpRequest request) {
        this.method = request.method().name();
        this.path = request.uri();
        this.scheme = request.scheme();
        this.http1Message = request.protocolVersion().majorVersion() == 1;
        this.methodSensitive = request.isMethodSensitive();
        this.pathSensitive = request.isUriSensitive();
        this.schemeSensitive = request.isSchemeSensitive();
        this.trailersSent = false;
    }

    void stageResponse(HttpResponse response) {
        this.statusCode = response.status().codeAsString();
        this.statusSensitive = response.isStatusSensitive();
        this.http1Message = response.protocolVersion().majorVersion() == 1;
        this.trailersSent = false;
    }

    void appendInitialHeaders(HttpHeaders headers) {
        if (!this.hasStartLine()) {
            throw this.error("initial headers without a pending start-line");
        }

        if (this.pendingHeaders == null) {
            this.pendingHeaders = HttpObjectUtils.newHeaders();
        }
        this.pendingHeaders.appendHeaders(headers);
    }

    void beginFields(Http2MessageFields fields, HttpHeaders headers) {
        this.singletonFields = 0;
        if (fields.status > 599) {
            throw error("invalid outgoing status");
        }

        boolean informational = fields.status > 0 && fields.status < 200;
        this.tunnel = StringUtils.equals("CONNECT", fields.method) || (this.stream.isRequestMethod(HttpMethod.CONNECT) && fields.status >= 200 && fields.status < 300);
        this.trailersForbidden = informational || fields.status == 204 || fields.status == 304;
        boolean statusForbidsBody = this.trailersForbidden || fields.status == 205;
        boolean headResponse = !this.tunnel && !statusForbidsBody && fields.status > 0 && this.stream.isRequestMethod(HttpMethod.HEAD);
        this.bodyForbidden = !this.tunnel && (statusForbidsBody || headResponse);
        this.contentLength = fields.contentLength;
        this.sentContentLength = 0;
        this.expectContinue = fields.expectContinue;
        this.traceRequest = StringUtils.equals("TRACE", fields.method);
        if (this.traceRequest && this.contentLength > 0) {
            throw error("TRACE requests must not contain content");
        }
        if (this.expectContinue && (this.contentLength == 0 || this.tunnel)) {
            throw error("100-continue requires request content");
        }
        boolean connectResponse = this.tunnel && fields.status > 0;
        boolean contentLengthForbidden = informational || fields.status == 204 || connectResponse;
        if (this.contentLength >= 0 && contentLengthForbidden) {
            throw error("Content-Length is prohibited for this response");
        }
        if (fields.status == 205 && this.contentLength > 0) {
            throw error("205 cannot declare nonempty content");
        }

        if (fields.status == 206 && !this.tunnel) {
            try {
                this.configurePartialContent(headers);
            } catch (HttpProtocolException failure) {
                throw error(failure.getMessage());
            }
        }
        this.checkFields(headers, false);
        this.optionsWithoutContentType = StringUtils.equals("OPTIONS", fields.method) && !HttpHeaderUtils.validOptionsContentType(headers.getString(HttpHeaderNames.CONTENT_TYPE));
        this.checkOptionsContent(this.contentLength);

        if (fields.method != null) {
            this.stream.recordRequestMethod(fields.method);
        }
        this.headersPhase = informational ? HeadersPhase.INFORMATIONAL : HeadersPhase.FINAL;
        if (this.tunnel && fields.status >= 200 && fields.status < 300) {
            this.stream.establishTunnel();
        }
    }

    private void configurePartialContent(HttpHeaders headers) {
        String range = headers.getString(HttpHeaderNames.CONTENT_RANGE);
        String boundary = HttpHeaderUtils.partialContentBoundary(headers.getString(HttpHeaderNames.CONTENT_TYPE), range);
        if (boundary != null) {
            if (this.bodyForbidden) {
                return;
            }
            if (this.contentLength == 0) {
                throw new HttpProtocolStateException("multipart 206 requires a body");
            }
            return;
        }

        long rangeLength = HttpContentRange.parse(range).length();
        if (this.contentLength >= 0 && !HttpContentRange.matchesLength(rangeLength, this.contentLength, true)) {
            throw new HttpProtocolStateException("Content-Length does not match the 206 byte range");
        }
    }

    void checkContent(int length, boolean end) {
        this.checkOptionsContent(length);
        if (this.traceRequest && length != 0) {
            throw error("TRACE requests must not contain content");
        }
        boolean missingResponseHeaders = this.headersPhase == HeadersPhase.AWAITING;
        if (missingResponseHeaders || (this.bodyForbidden && length != 0) || length > Long.MAX_VALUE - this.sentContentLength) {
            throw error("unexpected message content");
        }

        long total = this.sentContentLength + length;
        if (this.expectContinue && end && total == 0) {
            throw error("100-continue requires request content");
        }
        if (!this.bodyForbidden && !this.tunnel) {
            if (this.contentLength >= 0 && (total > this.contentLength || (end && total != this.contentLength))) {
                throw error("content does not match Content-Length");
            }
        }
    }

    void requireTrailers(int remaining) {
        boolean trailersDisallowed = this.headersPhase != HeadersPhase.FINAL || this.trailersForbidden || this.tunnel;
        if (trailersDisallowed || !this.stream.canSendData() || this.trailersSent) {
            throw this.error("unexpected trailers");
        }

        this.checkContent(remaining, true);
    }

    void recordValidatedContent(int length) {
        this.sentContentLength += length;
        this.contentValidated = true;
    }

    void validateNextContent(int length, boolean endStream) {
        if (!this.contentValidated) {
            this.checkContent(length, endStream);
            this.recordValidatedContent(length);
        }
    }

    int remainingBody(int length) {
        return length - this.bodyOffset;
    }

    Http2Frame nextDataFrame(ByteBuf body, int length, int chunk, boolean endStream) {
        byte[] bytes = new byte[chunk];
        body.getBytes(this.bodyOffset, bytes, 0, chunk);
        this.bodyOffset += chunk;
        int flags = endStream && this.bodyOffset == length ? Http2Flags.END_STREAM : Http2Flags.NONE;
        return Http2Frame.data(this.stream.streamId(), flags, bytes);
    }

    void checkTrailers(HttpHeaders fields) {
        this.checkFields(fields, true);
    }

    private void checkFields(HttpHeaders fields, boolean trailers) {
        try {
            long seen = HttpHeaderUtils.addSingletonFields(this.singletonFields, fields, true);
            // Full messages preflight their trailers before emitting initial HEADERS, then encode them later.
            if (!trailers) {
                this.singletonFields = seen;
            }
        } catch (HttpProtocolStateException failure) {
            throw error(failure.getMessage());
        }
        if (this.traceRequest) {
            fields.forEachHeader((name, value, sensitive) -> {
                if (sensitive || StringUtils.equals(name, HttpHeaderNames.AUTHORIZATION) || StringUtils.equals(name, HttpHeaderNames.PROXY_AUTHORIZATION) || StringUtils.equals(name, HttpHeaderNames.COOKIE)) {
                    throw error("TRACE requests must not contain sensitive fields");
                }
            });
        }
    }

    private void checkOptionsContent(long length) {
        if (this.optionsWithoutContentType && length > 0) {
            throw error("OPTIONS content requires a valid Content-Type");
        }
    }

    HttpProtocolStreamException error(String reason) {
        return new HttpProtocolStreamException(this.stream.streamId(), Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: " + reason);
    }

    void clearStartLine() {
        this.http1Message = false;
        this.method = null;
        this.path = null;
        this.scheme = null;
        this.statusCode = null;
        this.methodSensitive = false;
        this.pathSensitive = false;
        this.schemeSensitive = false;
        this.statusSensitive = false;
        if (this.pendingHeaders != null) {
            this.pendingHeaders.release();
            this.pendingHeaders = null;
        }
    }

    void completeMessage() {
        this.phase = 0;
        this.bodyOffset = 0;
        this.contentValidated = false;
        this.input.skipMessage(1);
    }

    void release() {
        this.canceled = true;
        this.connectionFields = Set.of();
        this.clearStartLine();
        this.input.discard();
    }
}
