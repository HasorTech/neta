/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import java.util.List;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;

/**
 * Encodes staged request-side {@link HttpObject} instances into outbound HTTP/1.x bytes.
 * <p>
 * This encoder accepts the same request object stream produced by {@link HttpRequestDecoder} and
 * serializes it back into HTTP/1.x wire format. It is typically used in client pipelines or on
 * the outbound side of a proxy path.
 * <p>
 * A single request usually enters the encoder as an ordered object stream:
 * <pre>
 *   [HttpRequest] -> [HttpHeaders]* -> [LastHttpHeaders] -> [HttpContent]* -> [TrailerHttpHeaders]* -> [LastHttpContent]
 * </pre>
 * Here {@code *} means the segment may appear zero or more times. The initial header section must
 * be closed by {@link LastHttpHeaders}, and aggregated objects are still encoded piece by piece
 * along the same staged dispatch path.
 * <p>
 * Typical usage:
 * <pre>
 *   ctx.addLastEncoder("http-req", new HttpRequestEncoder());
 * </pre>
 * <p>
 * Pipeline view:
 * <pre>
 *   HttpRequest + HttpHeaders + HttpContent ...
 *      -> HttpRequestEncoder
 *      -> socket bytes
 * </pre>
 * <p>
 * In transparent mode, the encoder no longer serializes HTTP syntax. Instead, it only accepts
 * {@link HttpByteBuf} and forwards the embedded payload directly. This corresponds to the outbound
 * half of an HTTP/1.x protocol upgrade.
 * <p><b>Ownership:</b> once a request-side {@link HttpObject} is consumed successfully by this
 * encoder, the encoder takes over its lifecycle and releases the source object after producing the
 * encoded output. Callers must not release messages that have already been handed off
 * successfully.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-02-18
 */
public class HttpRequestEncoder implements ProtoHandler<HttpObject, ByteBuf> {
    private static final Logger logger         = Logger.getLogger(HttpRequestEncoder.class);
    private static final byte[] CRLF           = { '\r', '\n' };
    private static final byte[] ZERO_CRLF_CRLF = { '0', '\r', '\n', '\r', '\n' };

    /**
     * Initializes the request encoder context.
     */
    @Override
    public void onInit(String name, int poolSize, ProtoContext context) {
        HttpContextImpl state = context.context(HttpContextImpl.class);
        if (state == null) {
            state = new HttpContextImpl().attach(context);
        }
        state.encodeRequests = true;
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
            logger.info("[HTTP-REQ-ENC] channel=" + channelId + " transparent-mode=" + modeEvent.isEnabled() + (changed ? "" : " (unchanged)"));
        }
        return true;
    }

    /**
     * Encodes request objects into an outbound byte stream.
     */
    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<ByteBuf> dst) throws Throwable {
        HttpContextImpl httpCtx = context.context(HttpContextImpl.class);
        HttpContextImpl.EncodeState reqCtx = httpCtx.reqEnc;
        if (!reqCtx.flushOutputs(dst)) {
            return ProtoStatus.Next;
        }

        while (src.hasMore()) {
            Object input = src.peekMessage();
            if (input != null && !(input instanceof HttpObject)) {
                // Invalid queue-owned input must not hold graceful close open.
                src.skipMessage(1);
                throw new HttpProtocolStateException("HTTP request encoder requires HttpObject input");
            }

            HttpObject head = (HttpObject) input;
            if (head == null) {
                src.takeMessage();
                continue;
            }

            if (httpCtx.isClosingAfterResponse() && head instanceof HttpRequest) {
                // A new start and anything after it cannot belong to the already accepted request.
                src.skipMessage(src.queueSize());
                throw new RequestAfterResponseCloseException();
            }

            // A full request can emit one head, one trailer block, three chunk buffers and one terminator.
            // Inspect framing in advance only when the destination may need staged output.
            boolean deferred = false;
            if (head.getClass() != DefaultFullHttpRequest.class || dst.slotSize() < 6) {
                int requiredSlots;
                try {
                    requiredSlots = this.requiredOutboundSlots(reqCtx, head, httpCtx.isRequestTransparent());
                } catch (RuntimeException failure) {
                    src.skipMessage(1);
                    throw failure;
                }
                if (requiredSlots > 0 && !dst.hasSlot()) {
                    return ProtoStatus.Next;
                }

                deferred = !ByteBufUtils.hasWritableSlots(dst, requiredSlots);
            }
            HttpObject msg = deferred ? reqCtx.deferInput(src, HttpRequestEncoder.class.getName()) : src.takeMessage();
            List<ByteBuf> outputs = reqCtx.prepareOutputs();
            boolean success = false;

            try {
                if (reqCtx.failed) {
                    throw new HttpProtocolStateException("HTTP request encoder has failed");
                }
                if (msg.isBad()) {
                    throw new HttpProtocolStateException("cannot send a bad HTTP object");
                }

                if (msg instanceof HttpRequest) {
                    httpCtx.recordRequest((HttpRequest) msg, true);
                }
                this.encodeMessage(reqCtx, context, msg, httpCtx.isRequestTransparent(), outputs);
                if (deferred) {
                    boolean drained = reqCtx.flushOutputs(dst);
                    success = true;
                    if (!drained) {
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
                        reqCtx.releaseAndReset();
                    }
                } else {
                    ByteBufUtils.releaseAll(outputs);
                    outputs.clear();
                    msg.release();
                }
            }
        }

        return ProtoStatus.Next;
    }

    @Override
    public ProtoStatus onError(ProtoContext context, Throwable error, ProtoExceptionHolder holder) {
        if (error instanceof RequestAfterResponseCloseException || HttpContextImpl.isModeSwitchRejected(error)) {
            return ProtoStatus.Next;
        }

        HttpContextImpl.EncodeState state = context.context(HttpContextImpl.class).reqEnc;
        state.releaseAndReset();
        state.failed = true;
        context.getChannel().close();
        return ProtoStatus.Next;
    }

    @Override
    public void onClose(ProtoContext context) {
        HttpContextImpl existing = context.context(HttpContextImpl.class);
        if (existing != null) {
            existing.reqEnc.releaseAndReset();
            existing.clearRequests();
        }
    }

    private static final class RequestAfterResponseCloseException extends HttpProtocolStateException {
        private RequestAfterResponseCloseException() {
            super("cannot send another HTTP request on a nonpersistent connection");
        }
    }

    private void encodeMessage(HttpContextImpl.EncodeState reqCtx, ProtoContext context, HttpObject msg, boolean transparentMode, List<ByteBuf> outputs) {
        boolean mergedInitialMetadata = msg instanceof HttpRequest && msg instanceof HttpHeaders && !(msg instanceof TrailerHttpHeaders);

        if (transparentMode) {
            if (!(msg instanceof HttpByteBuf)) {
                throw new HttpProtocolStateException("transparent mode only accepts HttpByteBuf on request encoder.");
            }

            this.appendDirectContent(this.takeOwnedContent((HttpByteBuf) msg), outputs);
            return;
        }

        if (msg instanceof HttpResponse || !(msg instanceof HttpRequest || msg instanceof HttpHeaders || msg instanceof HttpContent)) {
            throw new HttpProtocolStateException("request encoder requires request-side HTTP objects");
        }

        if (msg instanceof FullHttpRequest full && full.hasTrailingHeaders()) {
            HttpHeaderUtils.prepareHttp1TrailerHeaders(full, full.protocolVersion(), full.trailingHeaders());
        }
        if (msg instanceof HttpRequest) {
            if (mergedInitialMetadata) {
                this.handleRequestMetadataPart(reqCtx, context, (HttpRequest) msg, (HttpHeaders) msg, outputs);
            } else {
                this.handleRequestLinePart(reqCtx, context, (HttpRequest) msg, outputs);
            }
        }
        if (msg instanceof HttpHeaders && !mergedInitialMetadata) {
            this.handleHeadersPart(reqCtx, context, (HttpHeaders) msg, outputs);
        }
        if (msg instanceof HttpContent) {
            this.handleBodyPart(reqCtx, context, (HttpContent) msg, outputs);
        }
    }

    private int requiredOutboundSlots(HttpContextImpl.EncodeState reqCtx, HttpObject msg, boolean transparentMode) {
        if (transparentMode) {
            if (!(msg instanceof HttpByteBuf)) {
                throw new HttpProtocolStateException("transparent mode only accepts HttpByteBuf on request encoder.");
            }
            return directContentSlots(((HttpByteBuf) msg).content());
        }

        int requiredSlots = 0;
        boolean chunkedEncoding = reqCtx.chunked;
        boolean trailerStarted = reqCtx.trailerStarted;
        boolean fullTrailers = msg instanceof FullHttpRequest && ((FullHttpRequest) msg).hasTrailingHeaders();
        boolean mergedInitialMetadata = msg instanceof HttpRequest && msg instanceof HttpHeaders && !(msg instanceof TrailerHttpHeaders);

        if (msg instanceof HttpRequest) {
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
        if (msg instanceof HttpContent) {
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

    // line-part
    private void handleRequestLinePart(HttpContextImpl.EncodeState reqCtx, ProtoContext context, HttpRequest request, List<ByteBuf> outputs) {
        reqCtx.beginRequest(request);
        ByteBuf buf = context.byteBufAllocator().buffer(Http1Writer.requestLineSize(request));
        outputs.add(buf);
        Http1Writer.requestLine(buf, request);
        buf.markWriter();
    }

    private void handleRequestMetadataPart(HttpContextImpl.EncodeState reqCtx, ProtoContext context, HttpRequest request, HttpHeaders headers, List<ByteBuf> outputs) {
        if (HttpVersion.HTTP_0_9.equals(request.protocolVersion())) {
            this.handleRequestLinePart(reqCtx, context, request, outputs);
            this.handleInitialHeadersPart(reqCtx, context, headers, outputs);
            return;
        }

        reqCtx.beginRequest(request);
        int size = Http1Writer.size((long) Http1Writer.requestLineSize(request) + Http1Writer.headersSize(headers) + (headers instanceof LastHttpHeaders ? 2 : 0));
        ByteBuf buf = context.byteBufAllocator().buffer(size);
        outputs.add(buf);

        Http1Writer.requestLine(buf, request);
        reqCtx.checkTraceFields(headers);
        Http1Writer.headers(buf, headers, reqCtx);
        if (headers instanceof LastHttpHeaders) {
            reqCtx.finishHeaders();
            context.context(HttpContextImpl.class).recordUpgrade(reqCtx, true);
            context.context(HttpContextImpl.class).recordRequestPersistence(reqCtx, true);
            buf.writeBytes(CRLF, 0, CRLF.length);
        }
        buf.markWriter();
    }

    // header
    private void handleHeadersPart(HttpContextImpl.EncodeState reqCtx, ProtoContext context, HttpHeaders headers, List<ByteBuf> outputs) {
        if (headers instanceof TrailerHttpHeaders) {
            this.handleTrailerHeadersPart(reqCtx, context, headers, outputs);
            return;
        }
        this.handleInitialHeadersPart(reqCtx, context, headers, outputs);
    }

    private void handleInitialHeadersPart(HttpContextImpl.EncodeState reqCtx, ProtoContext context, HttpHeaders headers, List<ByteBuf> outputs) {
        reqCtx.requireHeaders();
        boolean closeHeaderSection = headers instanceof LastHttpHeaders;
        if (HttpVersion.HTTP_0_9.equals(reqCtx.protocolVersion)) {
            if (headers.headerSize() != 0) {
                throw new HttpProtocolStateException("HTTP/0.9 requests cannot contain headers");
            }

            if (closeHeaderSection) {
                reqCtx.finishHeaders();
                context.context(HttpContextImpl.class).recordRequestPersistence(reqCtx, true);
            }
            return;
        }

        ByteBuf buf = context.byteBufAllocator().buffer(Http1Writer.size((long) Http1Writer.headersSize(headers) + (closeHeaderSection ? 2 : 0)));
        outputs.add(buf);

        reqCtx.checkTraceFields(headers);
        Http1Writer.headers(buf, headers, reqCtx);
        if (closeHeaderSection) {
            reqCtx.finishHeaders();
            context.context(HttpContextImpl.class).recordUpgrade(reqCtx, true);
            context.context(HttpContextImpl.class).recordRequestPersistence(reqCtx, true);
            buf.writeBytes(CRLF, 0, CRLF.length);
        }
        buf.markWriter();
    }

    private void handleTrailerHeadersPart(HttpContextImpl.EncodeState reqCtx, ProtoContext context, HttpHeaders headers, List<ByteBuf> outputs) {
        reqCtx.beginTrailers(headers);
        ByteBuf buf = context.byteBufAllocator().buffer(Http1Writer.size((long) Http1Writer.headersSize(headers) + (reqCtx.trailerStarted ? 0 : 3)));
        outputs.add(buf);

        if (!reqCtx.trailerStarted) {
            buf.writeByte((byte) '0');
            buf.writeBytes(CRLF, 0, CRLF.length);
            reqCtx.trailerStarted = true;
        }
        Http1Writer.headers(buf, headers, null);
        buf.markWriter();
    }

    // body
    private void handleBodyPart(HttpContextImpl.EncodeState reqCtx, ProtoContext context, HttpContent content, List<ByteBuf> outputs) {
        reqCtx.content(content);
        if (content instanceof LastHttpContent) {
            this.encodeLastContent(reqCtx, context, (LastHttpContent) content, outputs);
        } else {
            this.encodeContent(reqCtx, context, content, outputs);
        }
    }

    private void encodeContent(HttpContextImpl.EncodeState reqCtx, ProtoContext context, HttpContent content, List<ByteBuf> outputs) {
        ByteBuf body = this.takeOwnedContent(content);
        if (reqCtx.chunked) {
            this.appendChunkContent(context, body, outputs);
        } else {
            this.appendDirectContent(body, outputs);
        }
    }

    private void encodeLastContent(HttpContextImpl.EncodeState reqCtx, ProtoContext context, LastHttpContent lastContent, List<ByteBuf> outputs) {
        ByteBuf body = this.takeOwnedContent(lastContent);
        if (lastContent instanceof FullHttpRequest full && full.hasTrailingHeaders()) {
            this.appendChunkContent(context, body, outputs);
            this.handleTrailerHeadersPart(reqCtx, context, full.trailingHeaders(), outputs);
            this.appendTrailingHeadersTerminator(context, outputs);
        } else if (reqCtx.trailerStarted) {
            if (reqCtx.chunked) {
                this.appendChunkContent(context, body, outputs);
            } else {
                this.appendDirectContent(body, outputs);
            }
            this.appendTrailingHeadersTerminator(context, outputs);
        } else if (reqCtx.chunked) {
            this.appendChunkContent(context, body, outputs);
            this.appendLastChunk(context, outputs);
        } else {
            this.appendDirectContent(body, outputs);
        }
        context.context(HttpContextImpl.class).completeRequest(reqCtx.upgrade);
        reqCtx.finishMessage();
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
            // The source wrapper still owns the empty buffer and releases it when encoding finishes.
            return null;
        }

        return content.transferContent();
    }

    private ByteBuf takeOwnedContent(HttpByteBuf content) {
        ByteBuf body = content.content();
        if (body == null || body.readableBytes() == 0) {
            // The source wrapper still owns the empty buffer and releases it when encoding finishes.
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
