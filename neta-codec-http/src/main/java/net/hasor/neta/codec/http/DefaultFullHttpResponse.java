/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import java.util.List;
import java.util.Set;
import net.hasor.neta.bytebuf.ByteBuf;

/**
 * Default implementation of {@link FullHttpResponse}.
 * <p>
 * This object represents a fully aggregated response and combines the status line,
 * header view, and aggregated content in a single instance.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-02-18
 */
public class DefaultFullHttpResponse extends AbstractHttpObject<FullHttpResponse> implements FullHttpResponse {
    private final HttpResponse              responseLine;
    private final DefaultHttpHeaders        headers;
    private       DefaultTrailerHttpHeaders trailers;
    private       ByteBuf                   contentBuffer;
    private       boolean                   releasing;

    /**
     * Create an aggregated response with empty content and empty headers.
     * @param version HTTP version
     * @param status HTTP response status
     */
    public DefaultFullHttpResponse(HttpVersion version, HttpStatus status) {
        this(new DefaultHttpResponse(version, status), null, null, ByteBuf.EMPTY);
    }

    /**
     * Create an aggregated response with the specified content and empty headers.
     * @param version HTTP version
     * @param status HTTP response status
     * @param content aggregated payload
     */
    public DefaultFullHttpResponse(HttpVersion version, HttpStatus status, ByteBuf content) {
        this(new DefaultHttpResponse(version, status), null, null, content);
    }

    DefaultFullHttpResponse(HttpResponse responseLine, DefaultHttpHeaders headers, DefaultTrailerHttpHeaders trailers, ByteBuf content) {
        this.responseLine = requireResponseLine(responseLine);
        this.headers = headers != null ? headers : new DefaultHttpHeaders();
        this.trailers = trailers;
        this.contentBuffer = DefaultHttpContent.appendOwned(ByteBuf.EMPTY, content);

        this.inheritHttpObjectState(responseLine);
        if (this.headers.isBad()) {
            this.setBadState(this.headers.badReason());
        }
        if (this.trailers != null && this.trailers.isBad()) {
            this.setBadState(this.trailers.badReason());
        }
    }

    /**
     * Create an aggregated response from a status line, body payload, and zero or more header blocks.
     * Initial and trailer blocks are merged independently in-order.
     * @param responseLine status line object
     * @param content aggregated payload
     * @param headerBlocks header blocks to merge into the final header view
     */
    public DefaultFullHttpResponse(DefaultHttpResponse responseLine, ByteBuf content, HttpHeaders... headerBlocks) {
        this(requireResponseLine(responseLine), DefaultHttpHeaders.mergeInitialHeaders(headerBlocks), null, content);
        if (headerBlocks != null) {
            for (HttpHeaders block : headerBlocks) {
                if (block instanceof TrailerHttpHeaders) {
                    this.trailingHeaders().appendHeaders(block);
                    if (block.isBad()) {
                        this.markBad(block.badReason());
                    }
                }
            }
        }
    }

    private static HttpResponse requireResponseLine(HttpResponse responseLine) {
        if (responseLine == null) {
            throw new IllegalArgumentException("responseLine must not be null");
        }
        return responseLine;
    }

    @Override
    protected FullHttpResponse self() {
        return this;
    }

    @Override
    public FullHttpResponse streamId(long streamId) {
        super.streamId(streamId);
        this.responseLine.streamId(streamId);
        this.headers.streamId(streamId);
        if (this.trailers != null) {
            this.trailers.streamId(streamId);
        }
        return this;
    }

    @Override
    public boolean hasTrailingHeaders() {
        return this.trailers != null && this.trailers.headerSize() > 0;
    }

    @Override
    public TrailerHttpHeaders trailingHeaders() {
        if (this.trailers == null) {
            this.trailers = new DefaultTrailerHttpHeaders();
            this.trailers.streamId(this.streamId());
        }
        return this.trailers;
    }

    @Override
    public FullHttpResponse markBad(String reason) {
        super.markBad(reason);
        this.responseLine.markBad(reason);
        return this;
    }

    //

    @Override
    public HttpVersion protocolVersion() {
        return this.responseLine.protocolVersion();
    }

    /**
     * Set the protocol version on the aggregated response.
     * @param version protocol version
     * @return current response instance
     */
    @Override
    public HttpResponse protocolVersion(HttpVersion version) {
        this.responseLine.protocolVersion(version);
        return this;
    }

    public String protocolVersionText() {
        return this.responseLine.protocolVersion().text();
    }

    @Override
    public HttpStatus status() {
        return this.responseLine.status();
    }

    @Override
    public boolean isStatusSensitive() {
        return this.responseLine.isStatusSensitive();
    }

    @Override
    public FullHttpResponse status(HttpStatus status, boolean sensitive) {
        this.responseLine.status(status, sensitive);
        return this;
    }

    /**
     * Set the response status on the aggregated response.
     * @param status response status
     * @return current response instance
     */
    @Override
    public HttpResponse status(HttpStatus status) {
        this.responseLine.status(status);
        return this;
    }

    @Override
    public String statusText() {
        return this.responseLine.statusText();
    }

    @Override
    public String reasonText() {
        return this.responseLine.reasonText();
    }

    @Override
    public HttpResponse reasonText(String reason) {
        this.responseLine.reasonText(reason);
        return this;
    }

    //

    @Override
    public FullHttpResponse addHeader(String name, String value) {
        this.headers.addHeader(name, value);
        return this;
    }

    @Override
    public FullHttpResponse addHeader(String name, String value, boolean sensitive) {
        this.headers.addHeader(name, value, sensitive);
        return this;
    }

    @Override
    public void forEachHeader(HeaderConsumer consumer) {
        this.headers.forEachHeader(consumer);
    }

    @Override
    public FullHttpResponse setHeader(String name, String value) {
        this.headers.setHeader(name, value);
        return this;
    }

    @Override
    public FullHttpResponse clearHeader() {
        this.headers.clearHeader();
        return this;
    }

    @Override
    public FullHttpResponse removeHeader(String name) {
        this.headers.removeHeader(name);
        return this;
    }

    @Override
    public FullHttpResponse appendHeaders(HttpHeaders headers) {
        this.headers.appendHeaders(headers);
        return this;
    }

    @Override
    public List<String> getValues(String name) {
        return this.headers.getValues(name);
    }

    @Override
    public String getString(String name) {
        return this.headers.getString(name);
    }

    @Override
    public int getInt(String name, int defaultValue) {
        return this.headers.getInt(name, defaultValue);
    }

    @Override
    public long getLong(String name, long defaultValue) {
        return this.headers.getLong(name, defaultValue);
    }

    @Override
    public boolean containsHeader(String name) {
        return this.headers.containsHeader(name);
    }

    @Override
    public Set<String> headerNames() {
        return this.headers.headerNames();
    }

    @Override
    public int headerSize() {
        return this.headers.headerSize();
    }

    boolean hasDefaultStatusLine() {
        return this.responseLine.getClass() == DefaultHttpResponse.class;
    }

    DefaultHttpHeaders headerBlock() {
        return this.headers;
    }

    //

    @Override
    public ByteBuf content() {
        return this.contentBuffer;
    }

    @Override
    public ByteBuf transferContent() {
        ByteBuf current = this.contentBuffer;
        this.contentBuffer = ByteBuf.EMPTY;
        return current == null ? ByteBuf.EMPTY : current;
    }

    /**
     * Append a content chunk to the aggregated payload.
     * <p>
     * Appending a {@link HttpContent} transfers its current payload ownership into
     * this full response. The wrapper itself remains independently releasable.
     * @param content content chunk to append
     */
    public void appendContent(HttpContent content) {
        if (content == null) {
            return;
        }

        this.contentBuffer = DefaultHttpContent.appendOwned(this.contentBuffer, content.transferContent());
    }

    public void appendContent(ByteBuf content) {
        if (content == null) {
            throw new IllegalArgumentException("content must not be null");
        }

        this.contentBuffer = DefaultHttpContent.appendOwned(this.contentBuffer, content);
    }

    //

    @Override
    public String toString() {
        ByteBuf currentContent = this.content();
        int readableBytes = currentContent != null ? currentContent.readableBytes() : 0;
        return getClass().getSimpleName() + "(version: " + protocolVersionText() + ", status: " + statusText() + ' ' + reasonText() + ", headers: " + headerSize() + ", content: " + readableBytes + " bytes)";
    }

    /**
     * Release all state and buffers held by this aggregated response.
     */
    @Override
    public void release() {
        if (this.releasing) {
            return;
        }

        this.releasing = true;

        // Detach owned parts before a release callback can reenter this message.
        DefaultTrailerHttpHeaders trailers = this.trailers;
        ByteBuf content = this.contentBuffer;
        this.trailers = null;
        this.contentBuffer = ByteBuf.EMPTY;
        this.resetHttpObjectState();
        try {
            Throwable failure = HttpObjectCleanup.release(this.responseLine, null);
            failure = HttpObjectCleanup.release(this.headers, failure);
            failure = HttpObjectCleanup.release(trailers, failure);
            failure = HttpObjectCleanup.release(content, failure);
            HttpObjectCleanup.rethrow(failure);
        } finally {
            this.releasing = false;
        }
    }
}
