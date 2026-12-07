/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import java.nio.charset.StandardCharsets;
import java.util.List;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;

/**
 * Encodes staged response-side {@link HttpObject} instances into outbound HTTP/1.x bytes.
 * <p>
 * This encoder accepts the same response object stream produced by {@link HttpResponseDecoder} and
 * serializes it back into HTTP/1.x wire format. It is typically used in server pipelines or on
 * the outbound side of a proxy path.
 * <p>
 * A single response usually enters the encoder as an ordered object stream:
 * <pre>
 *   [HttpResponse] -> [HttpHeaders]* -> [LastHttpHeaders] -> [HttpContent]* -> [TrailerHttpHeaders]* -> [LastHttpContent]
 * </pre>
 * Here {@code *} means the segment may appear zero or more times. The initial header section must
 * be closed by {@link LastHttpHeaders}. For close-delimited responses, the final
 * {@link LastHttpContent} may be omitted because connection close marks the end of the message.
 * Aggregated responses such as {@link FullHttpResponse} are still encoded piece by piece along the
 * same staged dispatch path.
 * <p>
 * Typical usage:
 * <pre>
 *   ctx.addLastEncoder("http-resp", new HttpResponseEncoder());
 * </pre>
 * <p>
 * Pipeline view:
 * <pre>
 *   HttpResponse + HttpHeaders + HttpContent ...
 *      -> HttpResponseEncoder
 *      -> socket bytes
 * </pre>
 * <p>
 * In transparent mode, the encoder no longer serializes HTTP syntax. Instead, it only accepts
 * {@link HttpByteBuf} and forwards the embedded payload directly. This corresponds to the outbound
 * half of an HTTP/1.x protocol upgrade.
 * <p><b>Ownership:</b> once a response-side {@link HttpObject} is consumed successfully by this
 * encoder, the encoder takes over its lifecycle and releases the source object after producing the
 * encoded output. Callers must not release messages that have already been handed off
 * successfully.
 * <p><b>Thread safety:</b> this handler is stateless by itself. Per-connection state is stored in
 * {@link HttpContextImpl} attached to the {@link ProtoContext}, so a single instance can be shared
 * safely across multiple connections or pipelines.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-02-18
 */
public class HttpResponseEncoder implements ProtoHandler<HttpObject, ByteBuf> {
    private static final Logger logger           = Logger.getLogger(HttpResponseEncoder.class);
    private static final byte[] CRLF             = { '\r', '\n' };
    private static final byte[] ZERO_CRLF_CRLF   = { '0', '\r', '\n', '\r', '\n' };
    private static final byte[] CONNECTION_CLOSE = "connection: close\r\n".getBytes(StandardCharsets.US_ASCII);

    /**
     * Initializes the response encoder context.
     */
    @Override
    public void onInit(String name, int poolSize, ProtoContext context) {
        HttpContextImpl state = context.context(HttpContextImpl.class);
        if (state == null) {
            state = new HttpContextImpl().attach(context);
        }
        state.encodeResponses = true;
    }

    @Override
    public void onActive(ProtoContext context) {
        context.context(HttpContextImpl.class).activate(context);
    }

    /**
     * Handles transparent mode switching events.
     */
    @Override
    public boolean onEvent(ProtoContext context, SoEvent event) {
        if (event.getEventType() != HttpThroughEvent.class) {
            return true;
        }

        HttpThroughEvent modeEvent = (HttpThroughEvent) event.getData();
        HttpContextImpl httpCtx = context.context(HttpContextImpl.class);
        boolean changed = httpCtx.switchTransparentMode(modeEvent.isEnabled(), modeEvent.streamId());
        if (context.getConfig().isPrintLog()) {
            long channelId = context.getChannel().getChannelId();
            logger.info("[HTTP-RESP-ENC] channel=" + channelId + " transparent-mode=" + modeEvent.isEnabled() + (changed ? "" : " (unchanged)"));
        }
        return true;
    }

    /**
     * Encodes response objects into an outbound byte stream.
     */
    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<ByteBuf> dst) throws Throwable {
        HttpContextImpl httpCtx = context.context(HttpContextImpl.class);
        HttpContextImpl.EncodeState respCtx = httpCtx.respEnc;
        if (!respCtx.flushOutputs(dst)) {
            return ProtoStatus.Next;
        }
        if (respCtx.closePending) {
            context.getChannel().close();
            if (src.hasMore()) {
                src.skipMessage(src.queueSize());
                throw new HttpProtocolStateException("HTTP output after the terminal response");
            }

            return ProtoStatus.Next;
        }

        httpCtx.publishResponses();

        while (src.hasMore()) {
            Object input = src.peekMessage();
            if (input != null && !(input instanceof HttpObject)) {
                // Invalid queue-owned input must not hold graceful close open.
                src.skipMessage(1);
                throw new HttpProtocolStateException("HTTP response encoder requires HttpObject input");
            }

            HttpObject head = (HttpObject) input;
            if (head == null) {
                src.takeMessage();
                continue;
            }

            int requiredSlots;
            try {
                requiredSlots = this.requiredOutboundSlots(httpCtx, respCtx, head, httpCtx.isTransparentMode());
            } catch (RuntimeException failure) {
                src.skipMessage(1);
                throw failure;
            }
            if (requiredSlots > 0 && !dst.hasSlot()) {
                return ProtoStatus.Next;
            }

            // A partially writable destination keeps the source queued until all encoded buffers are transferred.
            boolean deferred = !ByteBufUtils.hasWritableSlots(dst, requiredSlots);
            HttpObject msg = deferred ? respCtx.deferInput(src, HttpResponseEncoder.class.getName()) : src.takeMessage();
            List<ByteBuf> outputs = respCtx.prepareOutputs();
            boolean success = false;

            try {
                if (respCtx.failed) {
                    throw new HttpProtocolStateException("HTTP response encoder has failed");
                }
                if (msg.isBad()) {
                    throw new HttpProtocolStateException("cannot send a bad HTTP object");
                }

                this.encodeMessage(respCtx, context, msg, httpCtx.isTransparentMode(), outputs);
                if (deferred) {
                    boolean drained = respCtx.flushOutputs(dst);
                    success = true;
                    if (!drained) {
                        if (respCtx.closePending) {
                            context.getChannel().close();
                        }
                        return ProtoStatus.Next;
                    }
                } else {
                    if (!dst.offerMessage(outputs)) {
                        throw ProtoFullException.INSTANCE;
                    }

                    outputs.clear();
                    success = true;
                }
            } finally {
                if (deferred) {
                    if (!success) {
                        respCtx.releaseAndReset();
                    }
                } else {
                    ByteBufUtils.releaseAll(outputs);
                    outputs.clear();
                    msg.release();
                }
            }
            if (respCtx.closePending) {
                context.getChannel().close();
                return ProtoStatus.Next;
            }

            httpCtx.publishResponses();
        }

        return ProtoStatus.Next;
    }

    @Override
    public ProtoStatus onError(ProtoContext context, Throwable error, ProtoExceptionHolder holder) {
        if (HttpContextImpl.isModeSwitchRejected(error)) {
            return ProtoStatus.Next;
        }

        HttpContextImpl.EncodeState state = context.context(HttpContextImpl.class).respEnc;
        state.releaseAndReset();
        state.failed = true;
        context.getChannel().close();
        return ProtoStatus.Next;
    }

    @Override
    public void onClose(ProtoContext context) {
        HttpContextImpl existing = context.context(HttpContextImpl.class);
        if (existing != null) {
            existing.respEnc.releaseAndReset();
            existing.clearRequests();
        }
    }

    private void encodeMessage(HttpContextImpl.EncodeState respCtx, ProtoContext context, HttpObject msg, boolean transparentMode, List<ByteBuf> outputs) {
        boolean mergedInitialMetadata = msg instanceof HttpResponse && msg instanceof HttpHeaders && !(msg instanceof TrailerHttpHeaders);

        if (transparentMode) {
            if (!(msg instanceof HttpByteBuf)) {
                throw new HttpProtocolStateException("transparent mode only accepts HttpByteBuf on response encoder.");
            }

            this.appendDirectContent(this.takeOwnedContent((HttpByteBuf) msg), outputs);
            return;
        }

        if (msg instanceof HttpRequest || !(msg instanceof HttpResponse || msg instanceof HttpHeaders || msg instanceof HttpContent)) {
            throw new HttpProtocolStateException("response encoder requires response-side HTTP objects");
        }

        if (msg instanceof FullHttpResponse full && full.hasTrailingHeaders()) {
            if (HttpVersion.HTTP_0_9.equals(full.protocolVersion()) || HttpVersion.HTTP_0_9.equals(context.context(HttpContextImpl.class).responseRequestVersion())) {
                throw new HttpProtocolStateException("HTTP/0.9 responses cannot contain trailers");
            }

            if (full.status().forbidsResponseBody(context.context(HttpContextImpl.class).responseMethod(false))) {
                throw new HttpProtocolStateException("trailers on a response without a message body");
            }

            HttpHeaderUtils.prepareHttp1TrailerHeaders(full, full.protocolVersion(), full.trailingHeaders());
        }
        if (msg instanceof HttpResponse) {
            if (mergedInitialMetadata) {
                this.handleResponseMetadataPart(respCtx, context, (HttpResponse) msg, (HttpHeaders) msg, outputs);
            } else {
                this.handleStatusLinePart(respCtx, context, (HttpResponse) msg, outputs);
            }
        }
        if (msg instanceof HttpHeaders && !mergedInitialMetadata) {
            this.handleHeadersPart(respCtx, context, (HttpHeaders) msg, outputs);
        }
        if (msg instanceof HttpContent) {
            this.handleBodyPart(respCtx, context, (HttpContent) msg, outputs);
        }
    }

    private int requiredOutboundSlots(HttpContextImpl httpCtx, HttpContextImpl.EncodeState respCtx, HttpObject msg, boolean transparentMode) {
        if (transparentMode) {
            if (!(msg instanceof HttpByteBuf)) {
                throw new HttpProtocolStateException("transparent mode only accepts HttpByteBuf on response encoder.");
            }
            return directContentSlots(((HttpByteBuf) msg).content());
        }

        int requiredSlots = 0;
        boolean bodyForbidden = msg instanceof HttpResponse ? this.isBodyForbidden(httpCtx, (HttpResponse) msg) : respCtx.bodyForbidden;
        boolean chunkedEncoding = respCtx.chunked;
        boolean trailerStarted = respCtx.trailerStarted;
        boolean fullTrailers = msg instanceof FullHttpResponse && ((FullHttpResponse) msg).hasTrailingHeaders();
        boolean mergedInitialMetadata = msg instanceof HttpResponse && msg instanceof HttpHeaders && !(msg instanceof TrailerHttpHeaders);

        if (msg instanceof HttpResponse) {
            requiredSlots++;
            chunkedEncoding = false;
            trailerStarted = false;
        }
        if (msg instanceof HttpHeaders) {
            if (msg instanceof TrailerHttpHeaders) {
                requiredSlots++;
                chunkedEncoding = true;
                if (!trailerStarted) {
                    trailerStarted = true;
                }
            } else if (!mergedInitialMetadata) {
                requiredSlots++;
            }
            chunkedEncoding = fullTrailers || chunkedEncoding || HttpHeaderUtils.hasFinalChunkedCoding((HttpHeaders) msg);
        }
        if (msg instanceof HttpContent && !bodyForbidden) {
            ByteBuf body = ((HttpContent) msg).content();
            int bodySlots = chunkedEncoding ? chunkContentSlots(body) : directContentSlots(body);
            if (msg instanceof LastHttpContent) {
                requiredSlots += bodySlots;
                if (trailerStarted || chunkedEncoding) {
                    requiredSlots++;
                }
                if (fullTrailers) {
                    requiredSlots++;
                }
            } else {
                requiredSlots += bodySlots;
            }
        }

        return requiredSlots;
    }

    // status-line
    private void handleStatusLinePart(HttpContextImpl.EncodeState respCtx, ProtoContext context, HttpResponse response, List<ByteBuf> outputs) {
        this.startResponse(respCtx, context, response);
        if (respCtx.protocolVersion == HttpVersion.HTTP_0_9) {
            return;
        }

        ByteBufAllocator allocator = context.byteBufAllocator();
        ByteBuf buf = allocator.buffer(Http1Writer.statusLineSize(response));
        outputs.add(buf);
        Http1Writer.statusLine(buf, response, allocator == ByteBufAllocator.DEFAULT);
        buf.markWriter();
    }

    private void handleResponseMetadataPart(HttpContextImpl.EncodeState respCtx, ProtoContext context, HttpResponse response, HttpHeaders headers, List<ByteBuf> outputs) {
        this.startResponse(respCtx, context, response);
        if (respCtx.protocolVersion == HttpVersion.HTTP_0_9) {
            this.handleInitialHeadersPart(respCtx, context, headers, outputs);
            return;
        }

        this.sanitizeHeaders(respCtx, headers);
        boolean http10 = respCtx.protocolVersion == HttpVersion.HTTP_1_0;
        if (http10 && !respCtx.bodyForbidden && !respCtx.suppressFraming && response instanceof FullHttpResponse full) {
            ByteBuf content = full.content();
            boolean empty = content == null || content.readableBytes() == 0;
            // RFC 1945 §7.2 requires an explicit zero length for an empty ordinary response.
            if (empty && !headers.containsHeader(HttpHeaderNames.CONTENT_LENGTH) && !headers.containsHeader(HttpHeaderNames.TRANSFER_ENCODING)) {
                headers.setHeader(HttpHeaderNames.CONTENT_LENGTH, "0");
            }
        }

        int size = Http1Writer.size((long) Http1Writer.statusLineSize(response) + Http1Writer.headersSize(headers) + (headers instanceof LastHttpHeaders ? 2 + CONNECTION_CLOSE.length : 0));
        ByteBufAllocator allocator = context.byteBufAllocator();
        ByteBuf buf = allocator.buffer(size);
        outputs.add(buf);
        Http1Writer.statusLine(buf, response, allocator == ByteBufAllocator.DEFAULT);
        respCtx.checkTraceFields(headers);
        Http1Writer.headers(buf, headers, respCtx);
        if (headers instanceof LastHttpHeaders) {
            this.finishHeaders(respCtx, context, buf);
        }
        buf.markWriter();
    }

    private boolean isBodyForbidden(HttpContextImpl httpCtx, HttpResponse response) {
        // A 101 may include initial upgraded-protocol bytes (for example, the Hixie challenge).
        HttpStatus status = response.status();
        return status.code() != 101 && status.forbidsResponseBody(httpCtx.responseMethod(false));
    }

    private void startResponse(HttpContextImpl.EncodeState state, ProtoContext context, HttpResponse response) {
        HttpContextImpl httpCtx = context.context(HttpContextImpl.class);
        HttpVersion requestVersion = httpCtx.responseRequestVersion();
        boolean simple = HttpVersion.HTTP_0_9.equals(requestVersion) || HttpVersion.HTTP_0_9.equals(response.protocolVersion());
        if (simple && requestVersion != null && !HttpVersion.HTTP_0_9.equals(requestVersion)) {
            throw new HttpProtocolStateException("HTTP/0.9 response requires an HTTP/0.9 request");
        }

        state.begin(simple ? HttpVersion.HTTP_0_9 : response.protocolVersion(), false);
        HttpStatus status = response.status();
        int code = status.code();
        if (simple && (code < 200 || code > 599)) {
            throw new HttpProtocolStateException("HTTP/0.9 requires a final HTTP response status");
        }

        state.requestVersion = requestVersion;
        if (code < 200 && (simple || HttpVersion.HTTP_1_0.equals(state.requestVersion))) {
            throw new HttpProtocolStateException("informational responses require an HTTP/1.1 request");
        }

        state.bodyForbidden = this.isBodyForbidden(httpCtx, response);
        state.tunnel = status.opensConnectTunnel(httpCtx.responseMethod(false));
        // Unlike 204, a 205 still needs ordinary message framing, including a terminal zero chunk.
        state.emptyContentResponse = code == 205 && !state.tunnel;
        state.switching = code == 101;
        state.upgradeRequired = code == 426 && !simple;
        state.allowRequired = code == 405 && !simple;
        state.partialContent = code == 206 && !simple && !state.tunnel;
        if (!simple && (code == 401 || code == 407)) {
            state.requiredChallengeField = HttpHeaderUtils.requiredAuthenticationChallenge(response.status().codeAsString());
        }
        if (code == 100) {
            httpCtx.continueResponse(false);
        }
        state.informational = code < 200 && code != 101;
        state.suppressFraming = code < 200 || code == 204 || state.tunnel;
    }

    private void sanitizeHeaders(HttpContextImpl.EncodeState state, HttpHeaders headers) {
        if (state.suppressFraming) {
            headers.removeHeader(HttpHeaderNames.CONTENT_LENGTH);
            headers.removeHeader(HttpHeaderNames.TRANSFER_ENCODING);
        }
    }

    // header
    private void handleHeadersPart(HttpContextImpl.EncodeState respCtx, ProtoContext context, HttpHeaders headers, List<ByteBuf> outputs) {
        if (headers instanceof TrailerHttpHeaders) {
            if (respCtx.bodyForbidden) {
                throw new HttpProtocolStateException("trailers on a response without a message body");
            }
            this.handleTrailerHeadersPart(respCtx, context, headers, outputs);
        } else {
            respCtx.requireHeaders();
            this.sanitizeHeaders(respCtx, headers);
            this.handleInitialHeadersPart(respCtx, context, headers, outputs);
        }
    }

    private void handleInitialHeadersPart(HttpContextImpl.EncodeState respCtx, ProtoContext context, HttpHeaders headers, List<ByteBuf> outputs) {
        boolean closeHeaders = headers instanceof LastHttpHeaders;
        if (respCtx.protocolVersion == HttpVersion.HTTP_0_9) {
            if (headers.isBad()) {
                throw new HttpProtocolStateException("cannot send bad header block");
            }

            if (closeHeaders) {
                context.context(HttpContextImpl.class).finishResponseHeaders(respCtx);
            }
            return;
        }

        ByteBuf buf = context.byteBufAllocator().buffer(Http1Writer.size((long) Http1Writer.headersSize(headers) + (closeHeaders ? 2 + CONNECTION_CLOSE.length : 0)));
        outputs.add(buf);

        respCtx.checkTraceFields(headers);
        Http1Writer.headers(buf, headers, respCtx);
        if (closeHeaders) {
            this.finishHeaders(respCtx, context, buf);
        }
        buf.markWriter();
    }

    private void finishHeaders(HttpContextImpl.EncodeState state, ProtoContext context, ByteBuf buffer) {
        HttpContextImpl httpCtx = context.context(HttpContextImpl.class);
        if (httpCtx.finishResponseHeaders(state)) {
            buffer.writeBytes(CONNECTION_CLOSE);
        }
        if (state.switching) {
            httpCtx.validateUpgrade(state, false);
        }
        buffer.writeBytes(CRLF);
    }

    private void handleTrailerHeadersPart(HttpContextImpl.EncodeState respCtx, ProtoContext context, HttpHeaders headers, List<ByteBuf> outputs) {
        respCtx.beginTrailers(headers);
        ByteBuf buf = context.byteBufAllocator().buffer(Http1Writer.size((long) Http1Writer.headersSize(headers) + (respCtx.trailerStarted ? 0 : 3)));
        outputs.add(buf);

        if (!respCtx.trailerStarted) {
            buf.writeByte((byte) '0');
            buf.writeBytes(CRLF, 0, CRLF.length);
            respCtx.trailerStarted = true;
        }
        Http1Writer.headers(buf, headers, null);
        buf.markWriter();
    }

    // body
    private void handleBodyPart(HttpContextImpl.EncodeState respCtx, ProtoContext context, HttpContent content, List<ByteBuf> outputs) {
        respCtx.content(content);
        if (respCtx.bodyForbidden) {
            if (content instanceof LastHttpContent) {
                this.finishResponse(respCtx, context);
            }
            return;
        }

        if (content instanceof LastHttpContent) {
            this.encodeLastContent(respCtx, context, (LastHttpContent) content, outputs);
        } else {
            this.encodeContent(respCtx, context, content, outputs);
        }
    }

    private void encodeContent(HttpContextImpl.EncodeState respCtx, ProtoContext context, HttpContent content, List<ByteBuf> outputs) {
        ByteBuf body = this.takeOwnedContent(content);
        if (respCtx.chunked) {
            this.appendChunkContent(context, body, outputs);
        } else {
            this.appendDirectContent(body, outputs);
        }
    }

    private void encodeLastContent(HttpContextImpl.EncodeState respCtx, ProtoContext context, LastHttpContent lastContent, List<ByteBuf> outputs) {
        ByteBuf body = this.takeOwnedContent(lastContent);

        if (lastContent instanceof FullHttpResponse full && full.hasTrailingHeaders()) {
            this.appendChunkContent(context, body, outputs);
            this.handleTrailerHeadersPart(respCtx, context, full.trailingHeaders(), outputs);
            this.appendTrailingHeadersTerminator(context, outputs);
        } else if (respCtx.trailerStarted) {
            if (respCtx.chunked) {
                this.appendChunkContent(context, body, outputs);
            } else {
                this.appendDirectContent(body, outputs);
            }
            this.appendTrailingHeadersTerminator(context, outputs);
        } else if (respCtx.chunked) {
            this.appendChunkContent(context, body, outputs);
            this.appendLastChunk(context, outputs);
        } else {
            this.appendDirectContent(body, outputs);
        }

        this.finishResponse(respCtx, context);
    }

    private void finishResponse(HttpContextImpl.EncodeState state, ProtoContext context) {
        HttpContextImpl httpCtx = context.context(HttpContextImpl.class);
        boolean switching = state.switching;
        Http1Upgrade upgrade = switching ? httpCtx.responseUpgrade(false) : null;
        if (!state.informational) {
            httpCtx.completeResponse(false);
        }
        boolean tunnel = state.tunnel;
        state.finishMessage();
        if (switching) {
            httpCtx.enterUpgrade(upgrade);
        } else if (tunnel) {
            httpCtx.enterTunnel();
        }
    }

    private void appendChunkContent(ProtoContext context, ByteBuf body, List<ByteBuf> outputs) {
        if (body == null || body.readableBytes() == 0) {
            return;
        }

        // Own the payload before allocating its framing so a failed allocation releases it with the other outputs.
        int prefixIndex = outputs.size();
        outputs.add(body);
        ByteBuf prefix = context.byteBufAllocator().buffer(16);
        outputs.add(prefixIndex, prefix);
        Http1Writer.chunkSize(prefix, body.readableBytes());
        prefix.writeBytes(CRLF, 0, CRLF.length);
        prefix.markWriter();

        ByteBuf suffix = context.byteBufAllocator().buffer(CRLF.length);
        outputs.add(suffix);
        suffix.writeBytes(CRLF, 0, CRLF.length);
        suffix.markWriter();
    }

    private void appendDirectContent(ByteBuf body, List<ByteBuf> outputs) {
        if (body == null || body.readableBytes() == 0) {
            return;
        }
        outputs.add(body);
    }

    private void appendLastChunk(ProtoContext context, List<ByteBuf> outputs) {
        ByteBuf lastBuf = context.byteBufAllocator().buffer(ZERO_CRLF_CRLF.length);
        outputs.add(lastBuf);
        lastBuf.writeBytes(ZERO_CRLF_CRLF, 0, ZERO_CRLF_CRLF.length);
        lastBuf.markWriter();
    }

    private void appendTrailingHeadersTerminator(ProtoContext context, List<ByteBuf> outputs) {
        ByteBuf buf = context.byteBufAllocator().buffer(CRLF.length);
        outputs.add(buf);
        buf.writeBytes(CRLF, 0, CRLF.length);
        buf.markWriter();
    }

    private ByteBuf takeOwnedContent(HttpContent content) {
        ByteBuf body = content.content();
        if (body == null || body.readableBytes() == 0) {
            // Keep zero-byte ownership in the wrapper so the caller-side finally block releases it.
            return null;
        }

        return content.transferContent();
    }

    private ByteBuf takeOwnedContent(HttpByteBuf content) {
        ByteBuf body = content.content();
        if (body == null || body.readableBytes() == 0) {
            // Keep zero-byte ownership in the wrapper so the caller-side finally block releases it.
            return null;
        }

        return content.transferContent();
    }

    private static int directContentSlots(ByteBuf body) {
        return body == null || body.readableBytes() == 0 ? 0 : 1;
    }

    private static int chunkContentSlots(ByteBuf body) {
        return body == null || body.readableBytes() == 0 ? 0 : 3;
    }

}
