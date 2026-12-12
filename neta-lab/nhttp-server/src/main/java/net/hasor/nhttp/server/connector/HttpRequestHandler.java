/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.server.connector;
import java.util.function.Supplier;
import net.hasor.cobble.ExceptionUtils;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpChannel;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.Http2GoawayEvent;
import net.hasor.neta.codec.http.h2.Http2ResetEvent;
import net.hasor.neta.codec.http.h3.Http3ResetEvent;
import net.hasor.nhttp.server.ServerConfig;
import net.hasor.nhttp.server.internal.InternalBodyChannel;

/**
 * IO-thread HTTP streaming request handler.
 *
 * <h3>Message flow</h3>
 * <p>The neta HTTP codec emits an ordered sequence of {@link HttpObject}s for each request:</p>
 * <ol>
 *   <li>{@link HttpRequest} — request line (method + URI + version)</li>
 *   <li>Zero or more {@link HttpHeaders} — header blocks</li>
 *   <li>{@link LastHttpHeaders} — marks the end of the header section</li>
 *   <li>Zero or more {@link HttpContent} — body chunks</li>
 *   <li>{@link LastHttpContent} — marks the end of the body (also an {@link HttpContent})</li>
 * </ol>
 *
 * <p>This handler accumulates all header blocks (step 2–3), and fires
 * {@link RequestDispatchCallback#onHttpRequest} once {@link LastHttpHeaders} arrives (step 3),
 * providing both the request line and the fully-assembled headers. Subsequent body chunks
 * (steps 4–5) are fed into the {@link InternalBodyChannel}.</p>
 *
 * <h3>maxContentLength guard</h3>
 * <p>When {@link ServerConfig#getMaxContentLength()} is positive, running byte count is tracked
 * across all {@link HttpContent} chunks. If the total exceeds that limit, the body channel is
 * closed and a 413 response is ordered after any earlier HTTP/1 responses. Non-positive values disable transport-level
 * request body size enforcement.</p>
 *
 * <h3>HTTP/2 support</h3>
 * <p>For HTTP/2, neta's per-stream partition ensures one instance per stream. Stream close
 * events ({@link Http2ResetEvent}, {@link Http2GoawayEvent}) close the body channel to unblock
 * the worker thread.</p>
 *
 * @author 赵永春 (zyc@hasor.net)
 */
class HttpRequestHandler implements ProtoHandler<HttpObject, Object> {
    private static final Logger logger = Logger.getLogger(HttpRequestHandler.class);

    private final boolean                 secure;
    private final ServerConfig            config;
    private final RequestDispatchCallback callback;

    // Per-request mutable state — reset on each new HttpRequest
    private HttpRequest         pendingRequestLine;
    private DefaultHttpHeaders  accumulatedHeaders;
    private InternalBodyChannel currentBodyChannel;
    private HttpResponseSink    currentResponseSink;
    private HttpVersion         activeProtocolVersion;
    private long                activeStreamId    = -1;
    private boolean             requestTerminated = false;
    private long                receivedBodyBytes = 0;
    private Supplier<Runnable>  waitForBodyAdmission;

    HttpRequestHandler(boolean secure, ServerConfig config, RequestDispatchCallback callback) {
        this.secure = secure;
        this.config = config;
        this.callback = callback;
    }

    // =========================================================================
    // ProtoHandler
    // =========================================================================

    @Override
    public ProtoStatus onMessage(ProtoContext ctx, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) {
        while (src.hasMore()) {
            HttpObject next = src.peekMessage();
            if (next instanceof HttpContent content && !(next instanceof FullHttpRequest) && !this.requestTerminated && this.currentBodyChannel != null) {
                boolean tooLarge = isContentLengthLimited() && content.content().readableBytes() > this.config.getMaxContentLength() - this.receivedBodyBytes;
                if (!tooLarge) {
                    InternalBodyChannel.Admission admission = this.currentBodyChannel.admit(content, this.waitForBodyAdmission);
                    if (admission == InternalBodyChannel.Admission.WAITING) {
                        // Multiplexed transports leave the connection available to other streams.
                        boolean multiplexed = this.activeProtocolVersion.majorVersion() >= 2;
                        boolean canWait = multiplexed ? src.queueSize() < src.getCapacity() : ctx.getChannel() instanceof TcpChannel;
                        if (canWait) {
                            return ProtoStatus.Next;
                        }

                        admission = InternalBodyChannel.Admission.REJECTED;
                    }
                    if (admission == InternalBodyChannel.Admission.REJECTED) {
                        this.requestTerminated = true;
                        sendErrorAndClose(ctx, 503, "Service Unavailable");
                        continue;
                    }
                }
            }

            HttpObject obj = src.takeMessage();
            if (obj == null) {
                continue;
            }

            if (obj instanceof FullHttpRequest) {
                onFullRequest(ctx, (FullHttpRequest) obj);
            } else if (obj instanceof HttpRequest && !(obj instanceof HttpHeaders)) {
                onRequestLine(obj);
            } else if (obj instanceof LastHttpHeaders) {
                onLastHeaders(ctx, (LastHttpHeaders) obj);
            } else if (obj instanceof HttpHeaders) {
                onHeaderBlock((HttpHeaders) obj);
            } else if (obj instanceof HttpContent) {
                onBodyChunk(ctx, (HttpContent) obj);
            }
        }
        return ProtoStatus.Next;
    }

    // =========================================================================
    // Per-object handlers
    // =========================================================================

    /** Resets per-request state when the request line arrives. */
    private void onRequestLine(HttpObject obj) {
        clearPendingRequest();
        this.pendingRequestLine = (HttpRequest) obj;
        this.accumulatedHeaders = new DefaultHttpHeaders();
        resetRequestState();
        this.activeProtocolVersion = this.pendingRequestLine.protocolVersion();
        this.activeStreamId = this.pendingRequestLine.streamId();
        closeBodyChannelIfPresent();
        this.currentResponseSink = null;
    }

    /** Appends a header block to the accumulated headers. */
    private void onHeaderBlock(HttpHeaders block) {
        try {
            if (this.accumulatedHeaders != null) {
                this.accumulatedHeaders.appendHeaders(block);
            }
        } finally {
            block.release();
        }
    }

    /**
     * End of headers — fire the callback with the fully assembled request line + headers.
     * Also creates the {@link InternalBodyChannel} and the {@link ResponseSink}.
     */
    private void onLastHeaders(ProtoContext ctx, LastHttpHeaders last) {
        onHeaderBlock(last);
        if (this.pendingRequestLine == null) {
            return;
        }

        HttpRequest line = this.pendingRequestLine;
        HttpHeaders headers = this.accumulatedHeaders;
        this.pendingRequestLine = null;
        this.accumulatedHeaders = null;
        this.activeProtocolVersion = line.protocolVersion();
        this.activeStreamId = line.streamId();
        this.requestTerminated = false;
        this.currentResponseSink = new HttpResponseSink(ctx, line, headers, this.config.getResponseOutputLimits());

        HttpStatus expectation = HttpRequestAdmission.check(ctx, this.secure, line, headers, this.config.getMaxContentLength());
        if (expectation != null && expectation != HttpStatus.CONTINUE) {
            this.requestTerminated = true;
            sendErrorAndClose(ctx, expectation.code(), expectation == HttpStatus.REQUEST_ENTITY_TOO_LARGE ? "Payload Too Large" : expectation.reasonPhrase());
            line.release();
            headers.release();
            return;
        }

        NetChannel channel = (NetChannel) ctx.getChannel();
        this.currentBodyChannel = new InternalBodyChannel(//
                this.config.getBodyQueueCapacity(), //
                this.config.getBackpressureStrategy(), //
                channel);
        InternalBodyChannel body = this.currentBodyChannel;
        this.waitForBodyAdmission = () -> () -> {
            try {
                ctx.fireEventRcv(BodyChannel.class, body);
            } catch (Throwable failure) {
                throw ExceptionUtils.toRuntime(failure);
            }
        };
        HttpResponseSink sink = this.currentResponseSink;

        boolean dispatched = false;

        try {
            this.callback.onHttpRequest(ctx, line, headers, body, sink, channel, this.secure);
            dispatched = true;
            if (expectation == HttpStatus.CONTINUE) {
                this.callback.onHttpContinue(channel, sink.protocolVersion(), body, sink::sendContinue);
            }
        } catch (Throwable e) {
            logger.warn("RequestDispatchCallback.onHttpRequest() threw an exception", e);
            try {
                closeBodyChannelIfPresent();
            } finally {
                // A later continue-scheduling failure cannot reclaim the container's metadata.
                if (!dispatched) {
                    releaseMetadata(line, headers);
                }
            }
        }
    }

    /** Handles an aggregated request that already carries headers and terminal body content. */
    private void onFullRequest(ProtoContext ctx, FullHttpRequest request) {
        clearPendingRequest();
        closeBodyChannelIfPresent();

        this.activeProtocolVersion = request.protocolVersion();
        this.activeStreamId = request.streamId();
        this.requestTerminated = false;
        this.currentResponseSink = new HttpResponseSink(ctx, request, request, this.config.getResponseOutputLimits());
        this.receivedBodyBytes = request.content().readableBytes();
        if (isContentLengthLimited() && this.receivedBodyBytes > this.config.getMaxContentLength()) {
            request.release();
            sendErrorAndClose(ctx, 413, "Payload Too Large");
            resetRequestState();
            return;
        }

        HttpStatus expectation = HttpRequestAdmission.check(ctx, this.secure, request, request, this.config.getMaxContentLength());
        if (expectation != null && expectation != HttpStatus.CONTINUE) {
            this.requestTerminated = true;
            sendErrorAndClose(ctx, expectation.code(), expectation == HttpStatus.REQUEST_ENTITY_TOO_LARGE ? "Payload Too Large" : expectation.reasonPhrase());
            request.release();
            resetRequestState();
            return;
        }

        NetChannel channel = (NetChannel) ctx.getChannel();
        this.currentBodyChannel = new InternalBodyChannel(//
                this.config.getBodyQueueCapacity(), //
                this.config.getBackpressureStrategy(), //
                channel);

        InternalBodyChannel body = this.currentBodyChannel;
        ResponseSink sink = this.currentResponseSink;
        DefaultHttpRequest line = null;
        DefaultHttpHeaders headers = new DefaultHttpHeaders();

        try {
            // Body consumption releases the full request, independently of container metadata.
            line = new DefaultHttpRequest(request);
            headers.appendHeaders(request);
            headers.streamId(request.streamId());
            if (request.isBad()) {
                headers.markBad(request.badReason());
            }
            this.callback.onHttpRequest(ctx, line, headers, body, sink, channel, this.secure);
        } catch (Throwable e) {
            logger.warn("RequestDispatchCallback.onHttpRequest() threw an exception", e);
            closeBodyChannelIfPresent();
            if (line != null) {
                line.release();
            }
            headers.release();
            request.release();
            this.receivedBodyBytes = 0;
            return;
        }

        boolean accepted = body.offer(request);
        if (!accepted) {
            sendErrorAndClose(ctx, 503, "Service Unavailable");
        }

        this.currentBodyChannel = null;
        resetRequestState();
    }

    /** Feeds a body chunk into the active {@link InternalBodyChannel}. */
    private void onBodyChunk(ProtoContext ctx, HttpContent content) {
        if (this.requestTerminated) {
            boolean lastChunk = content instanceof LastHttpContent;
            content.release();
            if (lastChunk) {
                resetRequestState();
            }
            return;
        }

        this.receivedBodyBytes += content.content().readableBytes();
        if (isContentLengthLimited() && this.receivedBodyBytes > this.config.getMaxContentLength()) {
            this.requestTerminated = true;
            boolean lastChunk = content instanceof LastHttpContent;
            content.release();
            sendErrorAndClose(ctx, 413, "Payload Too Large");
            if (lastChunk) {
                resetRequestState();
            }
            return;
        }

        if (this.currentBodyChannel != null) {
            boolean accepted = this.currentBodyChannel.offer(content);
            if (!accepted) {
                this.requestTerminated = true;
                sendErrorAndClose(ctx, 503, "Service Unavailable");
                return;
            }

            if (content instanceof LastHttpContent) {
                // Body complete; worker thread now drains the channel
                this.currentBodyChannel = null;
                resetRequestState();
            }
        } else {
            content.release();
        }
    }

    // =========================================================================
    // Lifecycle callbacks
    // =========================================================================

    /**
     * Stream cancellation closes the body channel to unblock the worker.
     */
    @Override
    public boolean onEvent(ProtoContext ctx, SoEvent event) throws Throwable {
        Object data = event.getData();
        if (data instanceof Http2ResetEvent || data instanceof Http2GoawayEvent || data instanceof Http3ResetEvent) {
            cancelRequest(ctx);
        }
        return true;
    }

    /** TCP close (HTTP/1.1) or partition close (HTTP/2). */
    @Override
    public void onClose(ProtoContext ctx) {
        cancelRequest(ctx);
    }

    private void cancelRequest(ProtoContext ctx) {
        try {
            if (this.currentResponseSink != null && this.currentResponseSink.cancel()) {
                this.callback.onHttpCancelled((NetChannel) ctx.getChannel(), this.currentResponseSink);
            }
        } finally {
            try {
                closeBodyChannelIfPresent();
            } finally {
                clearPendingRequest();
            }
        }
    }

    @Override
    public ProtoStatus onError(ProtoContext ctx, Throwable e, ProtoExceptionHolder eh) {
        clearPendingRequest();
        if (e instanceof HttpProtocolException failure) {
            int code = protocolExceptionToStatusCode(failure);
            String msg = code == HttpStatus.NOT_IMPLEMENTED.code() ? HttpStatus.NOT_IMPLEMENTED.reasonPhrase() : protocolExceptionToMessage(failure);
            logger.warn("HTTP protocol error [" + code + "]: " + e.getMessage());
            sendErrorAndClose(ctx, code, msg);
            eh.clear();
            return ProtoStatus.Stop;
        }

        closeBodyChannelIfPresent();
        return ProtoStatus.Next;
    }

    // =========================================================================
    // Internal helpers
    // =========================================================================

    private void clearPendingRequest() {
        HttpRequest line = this.pendingRequestLine;
        HttpHeaders headers = this.accumulatedHeaders;
        this.pendingRequestLine = null;
        this.accumulatedHeaders = null;
        releaseMetadata(line, headers);
    }

    private static void releaseMetadata(HttpRequest line, HttpHeaders headers) {
        try {
            if (line != null) {
                line.release();
            }
        } finally {
            if (headers != null) {
                headers.release();
            }
        }
    }

    private void closeBodyChannelIfPresent() {
        InternalBodyChannel body = this.currentBodyChannel;
        this.currentBodyChannel = null;
        if (body != null) {
            body.close();
        }
    }

    private boolean isContentLengthLimited() {
        return this.config.getMaxContentLength() > 0;
    }

    private void resetRequestState() {
        this.receivedBodyBytes = 0;
        this.requestTerminated = false;
        this.activeProtocolVersion = null;
        this.activeStreamId = -1;
        if (this.currentResponseSink != null && this.currentResponseSink.protocolVersion().majorVersion() < 2) {
            this.currentResponseSink = null;
        }
    }

    private void sendErrorAndClose(ProtoContext ctx, int code, String message) {
        try {
            HttpResponseSink sink = this.currentResponseSink;
            if (sink == null) {
                sink = new HttpResponseSink(ctx, this.activeProtocolVersion, this.activeStreamId, this.config.getResponseOutputLimits());
                this.currentResponseSink = sink;
            }

            Runnable response = sink.reject(code, message);
            if (response == null) {
                return;
            }

            InternalBodyChannel body = this.currentBodyChannel;
            this.currentBodyChannel = null;
            HttpProtocolException failure = new HttpProtocolException(HttpStatus.valueOf(code), message);
            Runnable finish = body == null ? response : () -> {
                body.fail(failure);
                response.run();
            };

            try {
                // Register the terminal response position before a woken worker can release it.
                this.callback.onHttpRejected((NetChannel) ctx.getChannel(), sink.protocolVersion(), body, finish);
            } finally {
                if (body != null) {
                    body.fail(failure);
                }
            }
        } catch (Throwable t) {
            logger.warn("Failed to send error response", t);
            ctx.getChannel().closeNow();
        }
    }

    private static int protocolExceptionToStatusCode(HttpProtocolException e) {
        if (HttpStatus.HTTP_VERSION_NOT_SUPPORTED.equals(e.status())) {
            return e.statusCode();
        }
        if (e instanceof HttpSizeLimitException limit && HttpStatus.NOT_IMPLEMENTED.equals(limit.status())) {
            return HttpStatus.NOT_IMPLEMENTED.code();
        } else if (e instanceof HttpInitialLineTooLongException) {
            return 414;
        } else if (e instanceof HttpHeaderTooLargeException) {
            return 431;
        } else if (e instanceof HttpContentTooLargeException) {
            return 413;
        } else {
            return 400;
        }
    }

    private static String protocolExceptionToMessage(HttpProtocolException e) {
        if (HttpStatus.HTTP_VERSION_NOT_SUPPORTED.equals(e.status())) {
            return e.getMessage();
        }
        if (e instanceof HttpInitialLineTooLongException) {
            return "URI Too Long";
        } else if (e instanceof HttpHeaderTooLargeException) {
            return "Request Header Fields Too Large";
        } else if (e instanceof HttpContentTooLargeException) {
            return "Content Too Large";
        } else {
            return "Bad Request";
        }
    }
}
