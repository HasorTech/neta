/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;

/**
 * Incrementally aggregates HTTP request objects into a {@link FullHttpRequest}.
 * Inbound request validation also handles expectations and automatic 413/417 responses.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-04-11
 */
public class HttpRequestAggregator extends AbstractHttpAggregator<HttpRequest> {
    private final boolean      respondToRequests;
    private       HttpStatus   pendingStatus;
    private       HttpVersion  pendingVersion;
    private       boolean      pendingKeepAlive;
    private       long         pendingStreamId;
    private       long         pendingSequence;
    private       ProtoContext pendingContext;

    public HttpRequestAggregator() {
        this(DEFAULT_MAX_CONTENT_LENGTH);
    }

    public HttpRequestAggregator(int maxContentLength) {
        this(maxContentLength, true);
    }

    HttpRequestAggregator(int maxContentLength, boolean respondToRequests) {
        super(maxContentLength);
        this.respondToRequests = respondToRequests;
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) throws Throwable {
        if (this.pendingStatus != null) {
            if (!this.responseReady(context.context(HttpContextImpl.class).publishedResponses())) {
                return ProtoStatus.Next;
            }

            HttpStatus status = this.pendingStatus;
            HttpVersion version = this.pendingVersion;
            long streamId = this.pendingStreamId;
            boolean keepAlive = this.pendingKeepAlive;
            this.clearPendingResponse(context);
            this.sendAutoResponse(context, version, streamId, status, keepAlive);
        }
        return super.onMessage(context, src, dst);
    }

    @Override
    public boolean onEvent(ProtoContext context, SoEvent event) {
        boolean propagate = super.onEvent(context, event);
        if (event.getEventType() == HttpThroughEvent.class) {
            this.clearPendingResponse(context);
        }
        return propagate;
    }

    @Override
    public void onClose(ProtoContext context) {
        this.clearPendingResponse(context);
        super.onClose(context);
    }

    @Override
    public ProtoStatus onError(ProtoContext context, Throwable error, ProtoExceptionHolder holder) throws Throwable {
        if (!(error instanceof SoReadTimeoutException) && !HttpContextImpl.isModeSwitchRejected(error)) {
            this.clearPendingResponse(context);
        }
        return super.onError(context, error, holder);
    }

    private boolean responseReady(long publishedSequence) {
        return this.pendingStatus != null && this.pendingSequence <= publishedSequence;
    }

    void resumeIfResponseReady(long publishedSequence) throws Throwable {
        // Keep the pending response until onMessage consumes it, waking the reader at most once.
        if (this.pendingContext != null && this.responseReady(publishedSequence)) {
            ProtoContext context = this.pendingContext;
            this.pendingContext = null;
            context.fireEventRcv(HttpContextImpl.ResponsePublished.class, HttpContextImpl.ResponsePublished.INSTANCE);
        }
    }

    private void clearPendingResponse(ProtoContext context) {
        if (this.pendingStatus != null) {
            context.context(HttpContextImpl.class).cancelResponseWait(this);
            this.pendingStatus = null;
            this.pendingVersion = null;
            this.pendingContext = null;
            this.resumeAggregation();
        }
    }

    private void respondInOrder(ProtoContext context, HttpVersion version, long streamId, long sequence, HttpStatus status, boolean keepAlive) {
        HttpContextImpl httpContext = context.context(HttpContextImpl.class);
        if (version.majorVersion() == 1 && httpContext.encodeResponses && sequence > httpContext.publishedResponses()) {
            this.pendingStatus = status;
            this.pendingVersion = version;
            this.pendingStreamId = streamId;
            this.pendingSequence = sequence;
            this.pendingKeepAlive = keepAlive;
            this.pendingContext = context;
            this.suspendAggregation();
            httpContext.awaitResponse(this);
            return;
        }

        this.sendAutoResponse(context, version, streamId, status, keepAlive);
    }

    private long requestSequence(HttpRequest request) {
        return request instanceof HttpRequestDecoder.DecodedRequest ? ((HttpRequestDecoder.DecodedRequest) request).sequence : -1;
    }

    @Override
    protected boolean isStartMessage(HttpObject msg) {
        return msg instanceof HttpRequest;
    }

    @Override
    protected HttpObject newFullMessage(ProtoContext context, HttpRequest message, DefaultHttpHeaders headers, DefaultTrailerHttpHeaders trailers, ByteBuf content) {
        if (context.getConfig().isPrintLog()) {
            logger.info(this.logPrefix() + " channel=" + context.getChannel().getChannelId() + " " + message.method() + " " + message.uri() + " streamId=" + message.streamId() + " contentLength=" + content.readableBytes());
        }
        return new DefaultFullHttpRequest(message, headers, trailers, content);
    }

    @Override
    boolean shouldNormalizeAggregatedHeaders(HttpRequest request) {
        // The HTTP/2 encoder delimits content by END_STREAM and validates any declared length.
        return this.respondToRequests || !HttpVersion.HTTP_2_0.equals(request.protocolVersion());
    }

    @Override
    protected String logPrefix() {
        return "[HTTP-REQ-AGG]";
    }

    /**
     * Validates the completed request head and applies expectation handling.
     */
    @Override
    protected void onHeadersClosed(ProtoContext context, HttpRequest message, HttpHeaders headers, long contentLength) {
        if (!this.respondToRequests) {
            super.onHeadersClosed(context, message, headers, contentLength);
            return;
        }
        if (contentLength > this.maxContentLength()) {
            this.rejectRequest(context, message, HttpStatus.REQUEST_ENTITY_TOO_LARGE, headers);
            return;
        }

        this.handleExpectation(context, message, headers);
    }

    /**
     * Sends a 413 response and switches to discard mode once the request body grows beyond the configured limit.
     */
    @Override
    protected boolean onContentTooLarge(ProtoContext context, HttpRequest message, HttpHeaders headers, int newLength) {
        if (!this.respondToRequests) {
            return false;
        }

        this.rejectRequest(context, message, HttpStatus.REQUEST_ENTITY_TOO_LARGE, headers);
        return true;
    }

    /**
     * Converts request-side protocol failures into HTTP auto-responses when enough request context is available.
     */
    @Override
    protected boolean handleProtocolError(ProtoContext context, HttpProtocolException e, boolean fromPipelineError, HttpRequest request, HttpHeaders headers) {
        if (!this.respondToRequests) {
            return super.handleProtocolError(context, e, fromPipelineError, request, headers);
        }
        if (request != null) {
            this.rejectRequest(context, request, e.status(), headers);
            return true;
        }

        HttpContextImpl httpContext = context.context(HttpContextImpl.class);
        HttpContextImpl.InboundMessageType inboundType = fromPipelineError ? httpContext.consumeInboundErrorType() : null;
        if (inboundType == HttpContextImpl.InboundMessageType.REQUEST) {
            this.clearPendingResponse(context);
            this.resetAggregation();
            long sequence = httpContext.inboundRequestSequence;
            if (httpContext.responseCompleted(sequence)) {
                context.getChannel().close();
            } else {
                this.respondInOrder(context, HttpVersion.HTTP_1_1, 0, sequence, e.status(), false);
            }
            return true;
        }

        this.resetAggregation();
        return false;
    }

    /**
     * Processes the {@code Expect} header after the request head has been fully assembled.
     */
    private void handleExpectation(ProtoContext context, HttpRequest request, HttpHeaders headers) {
        if (HttpVersion.HTTP_1_0.equals(request.protocolVersion())) {
            return;
        }

        HttpStatus expectation = HttpHeaderUtils.evaluateRequestExpectation(headers);
        if (expectation == null) {
            return;
        }
        if (expectation != HttpStatus.CONTINUE) {
            this.rejectRequest(context, request, expectation, headers);
            return;
        }

        this.respondInOrder(context, request.protocolVersion(), request.streamId(), this.requestSequence(request), HttpStatus.CONTINUE, true);
    }

    /**
     * Commits discard state before sending can re-enter the receive pipeline.
     */
    private void rejectRequest(ProtoContext context, HttpRequest request, HttpStatus status, HttpHeaders headers) {
        HttpVersion version = request.protocolVersion();
        long streamId = request.streamId();
        long sequence = this.requestSequence(request);
        boolean keepAlive = HttpHeaderUtils.isKeepAlive(version, headers);

        this.enterDiscardMode();
        this.respondInOrder(context, version, streamId, sequence, status, keepAlive);
    }

    private void sendAutoResponse(ProtoContext context, HttpVersion protocolVersion, long streamId, HttpStatus status, boolean keepAlive) {
        DefaultFullHttpResponse response = HttpObjectUtils.automaticResponse(protocolVersion, status);
        response.streamId(streamId);

        if (!keepAlive) {
            response.setHeader(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
        } else if (HttpVersion.HTTP_1_0.equals(protocolVersion)) {
            response.setHeader(HttpHeaderNames.CONNECTION, HttpHeaderValues.KEEP_ALIVE);
        }

        Future<?> sendFuture = context.sendData(response);
        boolean closeAfterResponse = !keepAlive && protocolVersion.majorVersion() == 1;
        if (sendFuture != null) {
            sendFuture.onFinal(sent -> {
                if (sent.getCause() != null) {
                    context.getChannel().closeNow();
                } else if (closeAfterResponse) {
                    context.getChannel().close();
                }
            });
        } else if (closeAfterResponse) {
            context.getChannel().close();
        }
        if (context.getConfig().isPrintLog()) {
            long channelID = context.getChannel().getChannelId();
            logger.info(this.logPrefix() + " channel=" + channelID + " auto-response status=" + status.code() + " keepAlive=" + keepAlive + " streamId=" + streamId);
        }
    }

}
