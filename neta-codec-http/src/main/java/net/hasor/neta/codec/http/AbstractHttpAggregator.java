/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.http.h2.Http2StreamEnd;

/**
 * Incrementally aggregates an ordered HTTP object stream.
 * <p>
 * Consumed header entries and content buffers belong to this handler until the terminal
 * {@link LastHttpContent} transfers them to a full message. Intermediate wrappers are
 * released as they are consumed; no receive-side staging queue is retained.
 * <p>One instance processes one message at a time. Multiplexed protocols must route each
 * stream to its own aggregator before aggregation. Unassigned content parts (stream ID zero)
 * belong to the current message; explicitly assigned parts must match that message's stream.</p>
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-04-11
 */
public abstract class AbstractHttpAggregator<M extends HttpObject> implements ProtoHandler<HttpObject, HttpObject> {

    public static final int    DEFAULT_MAX_CONTENT_LENGTH = 1048576;
    protected final     Logger logger                     = Logger.getLogger(this.getClass());
    private final       int    maxContentLength;

    private AggregateState            state   = AggregateState.IDLE;
    private M                         message;
    private long                      streamId;
    private DefaultHttpHeaders        headers;
    private DefaultTrailerHttpHeaders trailers;
    private ByteBuf                   content = ByteBuf.EMPTY;
    private int                       contentLength;
    private boolean                   headersClosedHandled;

    private boolean inputClosing;
    private boolean suspended;
    private long    modeResetSequence;
    private boolean discardingAbandoned;

    protected AbstractHttpAggregator() {
        this(DEFAULT_MAX_CONTENT_LENGTH);
    }

    protected AbstractHttpAggregator(int maxContentLength) {
        if (maxContentLength <= 0) {
            throw new IllegalArgumentException("maxContentLength must be positive");
        }
        this.maxContentLength = maxContentLength;
    }

    private enum AggregateState {
        IDLE,
        DISCARD,
        PADDING
    }

    @Override
    public void onInit(String name, int poolSize, ProtoContext context) {
        HttpContextImpl state = context.context(HttpContextImpl.class);
        if (state == null) {
            state = new HttpContextImpl().attach(context);
        }
        this.modeResetSequence = state.modeResetSequence;
    }

    @Override
    public boolean onEvent(ProtoContext context, SoEvent event) {
        if (event.getData() instanceof SoInputCloseEvent) {
            ((SoInputCloseEvent) event.getData()).defer();
            this.inputClosing = true;
            return false;
        }
        if (event.getEventType() != HttpThroughEvent.class) {
            return true;
        }

        HttpThroughEvent throughEvent = (HttpThroughEvent) event.getData();
        HttpContextImpl httpContext = context.context(HttpContextImpl.class);
        httpContext.switchTransparentMode(throughEvent.isEnabled(), throughEvent.streamId());
        this.resetForMode();
        this.modeResetSequence = httpContext.modeResetSequence;
        if (context.getConfig().isPrintLog()) {
            logger.info(this.logPrefix() + " channel=" + context.getChannel().getChannelId() + " transparent-mode=" + throughEvent.isEnabled() + ", aggregation reset");
        }
        return true;
    }

    @SuppressWarnings("unchecked")
    private ProtoStatus processMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) throws Throwable {
        HttpContextImpl httpContext = context.context(HttpContextImpl.class);
        httpContext.consumeInboundErrorType();
        try {
            // A mode event in the opposite direction may not visit this aggregator.
            if (this.modeResetSequence != httpContext.modeResetSequence) {
                this.resetForMode();
                this.modeResetSequence = httpContext.modeResetSequence;
            }
            while (src.hasMore()) {
                if (this.suspended) {
                    return ProtoStatus.Next;
                }

                HttpObject next = src.peekMessage();
                if (next == null) {
                    src.skipMessage(1);
                    continue;
                }

                // A connection-level aggregator must preserve the marker after the full message.
                if (next instanceof Http2StreamEnd) {
                    if (!dst.hasSlot()) {
                        return ProtoStatus.Next;
                    }
                    this.offerMessage(dst, src.takeMessage());
                    continue;
                }

                if (this.modeResetSequence != 0) {
                    if (HttpContextImpl.isAbandonedMessage(next)) {
                        SoUtils.release(src.takeMessage());
                        this.discardingAbandoned = true;
                        continue;
                    }
                    if (this.discardingAbandoned) {
                        if (next instanceof HttpRequest || next instanceof HttpResponse || next instanceof HttpByteBuf) {
                            this.discardingAbandoned = false;
                        } else {
                            SoUtils.release(src.takeMessage());
                            continue;
                        }
                    }
                }
                if (httpContext.isTransparentMode() && next instanceof HttpByteBuf && this.state == AggregateState.IDLE) {
                    if (!dst.hasSlot()) {
                        return ProtoStatus.Next;
                    }

                    this.offerMessage(dst, src.takeMessage());
                    continue;
                }

                if (this.state != AggregateState.IDLE) {
                    if (next instanceof HttpRequest || next instanceof HttpResponse) {
                        throw new HttpProtocolStateException("new HTTP message before the previous message ended; multiplexed streams require separate aggregators");
                    }
                    if (next.streamId() != 0 && next.streamId() != this.streamId) {
                        throw new HttpProtocolStateException("HTTP part belongs to stream " + next.streamId() + ", not current stream " + this.streamId);
                    }
                }
                if (this.state == AggregateState.DISCARD) {
                    boolean last = next instanceof LastHttpContent;
                    SoUtils.release(src.takeMessage());
                    if (last) {
                        this.clearState();
                    }
                    continue;
                }
                if (this.state == AggregateState.IDLE) {
                    if (next instanceof FullHttpRequest || next instanceof FullHttpResponse) {
                        if (!dst.hasSlot()) {
                            return ProtoStatus.Next;
                        }

                        this.offerMessage(dst, src.takeMessage());
                        continue;
                    }
                    if (!this.isStartMessage(next)) {
                        this.enterDiscardMode();
                        HttpProtocolException e = new HttpProtocolException("unexpected HTTP object for aggregation: " + next.getClass().getName());
                        if (this.handleProtocolError(context, e, false, null, null)) {
                            continue;
                        }

                        throw e;
                    }

                    this.message = (M) src.takeMessage();
                    this.streamId = this.message.streamId();
                    this.state = AggregateState.PADDING;
                    continue;
                }

                // Keep the terminal input while allowing downstream to free an output slot.
                boolean last = next instanceof LastHttpContent;
                if (last && !dst.hasSlot()) {
                    return ProtoStatus.Next;
                }

                this.appendPart(context, src.takeMessage());
                if (last) {
                    if (this.state == AggregateState.PADDING) {
                        this.emitAggregated(context, dst);
                    } else if (this.state == AggregateState.DISCARD) {
                        this.state = AggregateState.IDLE;
                    }
                }
            }

            return ProtoStatus.Next;
        } catch (Throwable e) {
            this.resetAggregation();
            throw e;
        }
    }

    private void appendPart(ProtoContext context, HttpObject part) {
        boolean releasePart = true;
        try {
            if (part.isBad()) {
                this.message.markBad(part.badReason());
            }
            if (part instanceof TrailerHttpHeaders) {
                if (!this.headersClosedHandled) {
                    throw new HttpProtocolStateException("trailer before the initial header section is complete");
                }

                HttpHeaderUtils.validateInboundFramingTrailers((HttpHeaders) part);
                if (this.trailers == null && part instanceof DefaultTrailerHttpHeaders) {
                    this.trailers = (DefaultTrailerHttpHeaders) part;
                    releasePart = false;
                } else {
                    if (this.trailers == null) {
                        this.trailers = HttpObjectUtils.newTrailers();
                    }
                    if (part.isBad()) {
                        this.trailers.markBad(part.badReason());
                    }
                    this.trailers.appendOrTransferHeaders((HttpHeaders) part);
                }
                this.trailers.streamId(this.message.streamId());
                return;
            }

            if (part instanceof HttpHeaders) {
                if (this.trailers != null) {
                    throw new HttpProtocolStateException("initial headers after the trailer section");
                }

                if (this.headers == null && part instanceof DefaultHttpHeaders) {
                    this.headers = (DefaultHttpHeaders) part;
                    releasePart = false;
                    this.headers.streamId(this.message.streamId());
                } else {
                    DefaultHttpHeaders merged = this.ensureHeaders();
                    if (part.isBad()) {
                        merged.markBad(part.badReason());
                    }
                    merged.appendOrTransferHeaders((HttpHeaders) part);
                }
                if (part instanceof LastHttpHeaders && !this.headersClosedHandled) {
                    this.headersClosedHandled = true;
                    long length = this.isContentExpected(this.message) ? this.headers.getLong(HttpHeaderNames.CONTENT_LENGTH, -1) : -1;
                    this.onHeadersClosed(context, this.message, this.headers, length);
                    if (this.state != AggregateState.PADDING) {
                        return;
                    }
                }
            }

            ByteBuf incoming = part instanceof HttpContent ? ((HttpContent) part).content() : part instanceof HttpByteBuf ? ((HttpByteBuf) part).content() : null;
            if (incoming == null) {
                return;
            }

            int readable = incoming.readableBytes();
            if (readable == 0) {
                return;
            }
            if (this.trailers != null) {
                throw new HttpProtocolStateException("content after the trailer section");
            }
            if (readable > this.maxContentLength - this.contentLength) {
                long newLength = (long) this.contentLength + readable;
                if (this.onContentTooLarge(context, this.message, this.ensureHeaders(), (int) Math.min(Integer.MAX_VALUE, newLength))) {
                    return;
                }

                throw new HttpContentTooLargeException("content length exceeds maximum: " + newLength + " > " + this.maxContentLength, this.maxContentLength, newLength);
            }

            ByteBuf transferred = part instanceof HttpContent ? ((HttpContent) part).transferContent() : ((HttpByteBuf) part).transferContent();
            try {
                this.content = this.content == ByteBuf.EMPTY && transferred == incoming ? transferred : DefaultHttpContent.appendOwned(this.content, transferred);
            } catch (Throwable e) {
                SoUtils.release(transferred);
                throw e;
            }
            this.contentLength += readable;
        } finally {
            if (releasePart) {
                part.release();
            }
        }
    }

    private DefaultHttpHeaders ensureHeaders() {
        if (this.headers == null) {
            this.headers = HttpObjectUtils.newLastHeaders();
            this.headers.streamId(this.message.streamId());
        }
        return this.headers;
    }

    private void emitAggregated(ProtoContext context, ProtoSndQueue<HttpObject> dst) throws ProtoFullException {
        DefaultHttpHeaders merged = this.ensureHeaders();
        boolean simpleRequest = this.message instanceof HttpRequest request && HttpVersion.HTTP_0_9.equals(request.protocolVersion());
        boolean simple = simpleRequest || this.message instanceof HttpResponse response && HttpVersion.HTTP_0_9.equals(response.protocolVersion());
        boolean contentExpected = !simple && !this.message.isBad() && this.isContentExpected(this.message);
        if (contentExpected && this.shouldNormalizeAggregatedHeaders(this.message)) {
            HttpHeaderUtils.normalizeAggregatedFraming(merged, this.contentLength);
        }
        // The full message now owns the start line, headers, trailers and body.
        HttpObject full = this.newFullMessage(context, this.message, merged, this.trailers, this.content);
        this.clearState();
        this.offerMessage(dst, full);
    }

    boolean shouldNormalizeAggregatedHeaders(M message) {
        return true;
    }

    private void offerMessage(ProtoSndQueue<HttpObject> dst, HttpObject message) throws ProtoFullException {
        if (message == null) {
            return;
        }

        boolean offered = false;
        try {
            offered = dst.offerMessage(message);
            if (!offered) {
                throw ProtoFullException.INSTANCE;
            }
        } finally {
            if (!offered) {
                message.release();
            }
        }
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) throws Throwable {
        if (!this.inputClosing) {
            return this.processMessage(context, src, dst);
        }

        ProtoStatus status = this.processMessage(context, src, dst);
        if (status != ProtoStatus.Next || src.hasMore() || this.suspended) {
            return status;
        }

        if (this.state == AggregateState.DISCARD) {
            // The rejected message was released; EOF ends discarding, not a successful message.
            this.clearState();
        }
        if (this.state != AggregateState.IDLE) {
            throw new HttpProtocolException("Incomplete HTTP message at end of input");
        }

        context.fireEventRcv(SoInputCloseEvent.class, SoInputCloseEvent.INSTANCE);
        return ProtoStatus.Next;
    }

    @Override
    public ProtoStatus onError(ProtoContext context, Throwable e, ProtoExceptionHolder eh) throws Throwable {
        if (e instanceof SoReadTimeoutException || HttpContextImpl.isModeSwitchRejected(e)) {
            return ProtoStatus.Next;
        }
        if (e instanceof HttpProtocolException && this.handleProtocolError(context, (HttpProtocolException) e, true, null, null)) {
            eh.clear();
            return ProtoStatus.Next;
        }

        if (!(e instanceof HttpContentTooLargeException && this.state == AggregateState.DISCARD)) {
            this.resetAggregation();
        }
        return ProtoStatus.Next;
    }

    @Override
    public void onClose(ProtoContext context) {
        this.resetAggregation();
    }

    protected final int maxContentLength() {
        return this.maxContentLength;
    }

    protected final boolean isDiscardMode() {
        return this.state == AggregateState.DISCARD;
    }

    /** Pause consumption while retaining input in the framework's capacity-accounted queue. */
    protected final void suspendAggregation() {
        this.suspended = true;
    }

    protected final void resumeAggregation() {
        this.suspended = false;
    }

    private void resetForMode() {
        // A complete decoded message can still have its terminal part queued upstream.
        if (HttpContextImpl.isDecodedMessage(this.message) && !HttpContextImpl.isAbandonedMessage(this.message)) {
            return;
        }

        boolean discard = this.discardingAbandoned || HttpContextImpl.isAbandonedMessage(this.message);
        this.resetAggregation();
        this.discardingAbandoned = discard;
    }

    /** Releases the partial message and returns to the initial state. */
    protected final void resetAggregation() {
        this.suspended = false;
        M oldMessage = this.message;
        DefaultHttpHeaders oldHeaders = this.headers;
        DefaultTrailerHttpHeaders oldTrailers = this.trailers;
        ByteBuf oldContent = this.content;
        this.clearState();
        try {
            SoUtils.release(oldMessage);
        } finally {
            try {
                SoUtils.release(oldHeaders);
            } finally {
                try {
                    SoUtils.release(oldTrailers);
                } finally {
                    SoUtils.release(oldContent);
                }
            }
        }
    }

    private void clearState() {
        this.discardingAbandoned = false;
        this.message = null;
        this.streamId = 0;
        this.headers = null;
        this.trailers = null;
        this.content = ByteBuf.EMPTY;
        this.contentLength = 0;
        this.headersClosedHandled = false;
        this.state = AggregateState.IDLE;
    }

    /** Releases the partial message and discards input through its terminal content. */
    protected final void enterDiscardMode() {
        long discardedStream = this.streamId;
        this.resetAggregation();
        this.streamId = discardedStream;
        this.state = AggregateState.DISCARD;
    }

    protected final boolean isHeadersClosedHandled() {
        return this.headersClosedHandled;
    }

    protected boolean handleProtocolError(ProtoContext context, HttpProtocolException e, boolean fromPipelineError, M message, HttpHeaders headers) {
        this.resetAggregation();
        return false;
    }

    /** Called once with all initial headers, before any following content is appended. */
    protected void onHeadersClosed(ProtoContext context, M message, HttpHeaders headers, long contentLength) {
        if (contentLength > this.maxContentLength) {
            throw new HttpContentTooLargeException("content length exceeds maximum: " + contentLength + " > " + this.maxContentLength, this.maxContentLength, contentLength);
        }
    }

    /** Whether length/coding fields describe content in this message rather than a representation. */
    protected boolean isContentExpected(M message) {
        return true;
    }

    /** Returns true after handling the rejected message; sending may already have advanced discard processing. */
    protected boolean onContentTooLarge(ProtoContext context, M message, HttpHeaders headers, int newLength) {
        return false;
    }

    protected abstract boolean isStartMessage(HttpObject msg);

    /**
     * Creates a full message, transferring ownership of all arguments on successful return.
     * On failure, ownership remains with the aggregator.
     */
    protected abstract HttpObject newFullMessage(ProtoContext context, M message, DefaultHttpHeaders headers, DefaultTrailerHttpHeaders trailers, ByteBuf content);

    protected abstract String logPrefix();
}
