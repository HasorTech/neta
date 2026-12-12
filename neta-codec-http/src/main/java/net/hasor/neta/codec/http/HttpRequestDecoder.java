/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import java.nio.charset.StandardCharsets;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.ssl.SslContext;

/**
 * Decodes inbound socket bytes into staged HTTP/1.x request objects.
 * <p>
 * This decoder implements the HTTP/1.x request parsing state machine. It is usually the first
 * protocol handler on the inbound side of an HTTP server pipeline, producing a staged stream of
 * {@link HttpObject} instances.
 * <p>
 * A single request typically appears downstream as an ordered object stream:
 * <pre>
 * [HttpRequest] -> [HttpHeaders]* -> [LastHttpHeaders] -> [HttpContent]* -> [TrailerHttpHeaders]* -> [LastHttpContent]
 * </pre>
 * Here {@code *} means the segment may appear zero or more times. If the initial header block is
 * complete in one pass, {@link LastHttpHeaders} is emitted directly. If the message has no
 * trailers, that segment is omitted.
 * <p>
 * Typical usage:
 * <pre>
 * ctx.addLastDecoder("http-req", new HttpRequestDecoder());
 * ctx.addLast("handler", requestHandler);
 * </pre>
 * <p>
 * Pipeline view:
 * <pre>
 * socket bytes
 * -> HttpRequestDecoder
 * -> HttpRequest + HttpHeaders + HttpContent ...
 * -> business handler
 * </pre>
 * <p>
 * When transparent mode is enabled, the decoder stops interpreting HTTP syntax and forwards the
 * raw payload wrapped as {@link HttpByteBuf}. This allows the same HTTP/1.x pipeline to carry
 * upgraded protocols such as WebSocket.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-02-18
 */
public class HttpRequestDecoder implements ProtoHandler<ByteBuf, HttpObject> {
    private static final Logger       logger                          = Logger.getLogger(HttpRequestDecoder.class);
    private static final HttpMethod[] STANDARD_METHODS                = {//
            HttpMethod.GET, HttpMethod.POST, HttpMethod.HEAD, HttpMethod.PUT, //
            HttpMethod.DELETE, HttpMethod.OPTIONS, HttpMethod.PATCH, HttpMethod.TRACE, HttpMethod.CONNECT };
    private static final int          DEFAULT_MAX_INITIAL_LINE_LENGTH = 8192;
    private static final int          DEFAULT_MAX_HEADER_SIZE         = 8192;
    private static final int          DEFAULT_MAX_CHUNK_SIZE          = 8192;
    private final        int          maxInitialLineLength;
    private final        int          maxHeaderSize;
    private final        int          maxChunkSize;

    /**
     * Creates a request decoder with the default limits.
     */
    public HttpRequestDecoder() {
        this(DEFAULT_MAX_INITIAL_LINE_LENGTH, DEFAULT_MAX_HEADER_SIZE, DEFAULT_MAX_CHUNK_SIZE);
    }

    /**
     * Creates a request decoder with explicit limits.
     * @param maxInitialLineLength the maximum length of the request line
     * @param maxHeaderSize the maximum total size allowed for all header fields
     * @param maxChunkSize the maximum output size of each content chunk
     */
    public HttpRequestDecoder(int maxInitialLineLength, int maxHeaderSize, int maxChunkSize) {
        if (maxInitialLineLength <= 0) {
            throw new IllegalArgumentException("maxInitialLineLength must be positive");
        }
        if (maxHeaderSize <= 0) {
            throw new IllegalArgumentException("maxHeaderSize must be positive");
        }
        if (maxChunkSize <= 0) {
            throw new IllegalArgumentException("maxChunkSize must be positive");
        }

        this.maxInitialLineLength = maxInitialLineLength;
        this.maxHeaderSize = maxHeaderSize;
        this.maxChunkSize = maxChunkSize;
    }

    /**
     * Initializes the request decoder context.
     */
    @Override
    public void onInit(String name, int poolSize, ProtoContext context) {
        HttpContextImpl state = context.context(HttpContextImpl.class);
        if (state == null) {
            state = new HttpContextImpl().attach(context);
        }
        state.decodeRequests = true;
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
        if (event.getData() instanceof SoInputCloseEvent) {
            ((SoInputCloseEvent) event.getData()).defer();
            context.context(HttpContextImpl.class).req.inputEnded = true;
            return false;
        }
        if (event.getEventType() != HttpThroughEvent.class) {
            return true;
        }

        HttpThroughEvent throughEvent = (HttpThroughEvent) event.getData();
        HttpContextImpl httpCtx = context.context(HttpContextImpl.class);
        boolean changed = httpCtx.switchTransparentMode(throughEvent.isEnabled(), throughEvent.streamId());

        if (context.getConfig().isPrintLog()) {
            long channelId = context.getChannel().getChannelId();
            logger.info("[HTTP-REQ] channel=" + channelId + " transparent-mode=" + throughEvent.isEnabled() + (changed ? "" : " (unchanged)"));
        }
        return true;
    }

    /**
     * Decodes the inbound byte stream into a sequence of request objects.
     */
    private ProtoStatus processMessage(ProtoContext context, HttpContextImpl httpCtx, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<HttpObject> dst) throws Throwable {
        if (httpCtx.req.pendingError != null) {
            src.skipMessage(src.queueSize());
            if (httpCtx.req.pendingErrorSequence > httpCtx.publishedResponses()) {
                return ProtoStatus.Next;
            }

            // EOF delivery can wait for downstream queues; the pipeline now owns that recovery.
            httpCtx.req.responseReadContext = null;
            throw httpCtx.req.pendingError;
        }
        if (httpCtx.req.failed) {
            src.skipMessage(src.queueSize());
            return ProtoStatus.Abort;
        }
        if (httpCtx.isRequestTransparent()) {
            return this.forwardTunnel(httpCtx, src, dst);
        }
        if (httpCtx.requestInputClosed) {
            httpCtx.req.releaseAndReset();
            src.skipMessage(src.queueSize());
            return ProtoStatus.Next;
        }
        if (httpCtx.awaitingConnectResponse()) {
            httpCtx.awaitConnectResponse(context, src.hasMore());
            return ProtoStatus.Next;
        }

        boolean printLog = context.getConfig().isPrintLog();
        long channelID = context.getChannel().getChannelId();
        HttpContextImpl.RequestDecodeState reqCtx = httpCtx.req;
        ByteBuf accumulator = null;

        try {
            while (true) {
                // Finish the request even when its last content filled the output queue.
                // The next handler can use that content to switch protocols immediately.
                boolean finishWithoutOutput = reqCtx.decoderPhase == HttpContextImpl.DecodePhase.READ_END && !reqCtx.emitEmptyEndContent;
                if (!finishWithoutOutput && !dst.hasSlot()) {
                    // Let downstream drain its queue; its writable callback resumes this decoder.
                    return ProtoStatus.Next;
                }
                switch (reqCtx.decoderPhase) {
                    // request
                    case READ_INITIAL: {
                        reqCtx.releaseAccumulator();
                        accumulator = null;
                        HttpRequest requestLine = this.decodeInitialLine(reqCtx, src, httpCtx.receivedRequests());
                        if (requestLine == null) {
                            return ProtoStatus.Next;
                        }

                        if (!HttpMethod.CONNECT.equals(requestLine.method())) {
                            String target = requestLine.uri();
                            if (target.startsWith("/") || StringUtils.equals(target, "*")) {
                                SslContext ssl = context.context(SslContext.class);
                                requestLine.scheme(ssl != null && ssl.isReady() ? "https" : "http");
                            } else {
                                // The validated absolute target, not a proxy field, determines the scheme.
                                requestLine.scheme(target.substring(0, target.indexOf(':')));
                            }
                        }
                        reqCtx.decoderPhase = HttpContextImpl.DecodePhase.READ_HEADER;
                        this.offerRequestObject(context, dst, httpCtx, requestLine, channelID, printLog);
                        break;
                    }
                    // header
                    case READ_HEADER: {
                        if (accumulator != null) {
                            reqCtx.finishInput(src);
                            reqCtx.releaseAccumulator();
                            accumulator = null;
                        }

                        HttpHeaders headers = this.decodeHeaders(reqCtx, src);
                        if (headers == null) {
                            return ProtoStatus.Next;
                        }

                        if (headers instanceof LastHttpHeaders) {
                            httpCtx.recordUpgrade(reqCtx, false);
                            httpCtx.recordRequestPersistence(reqCtx, false);
                        }
                        this.offerRequestObject(context, dst, httpCtx, headers, channelID, printLog);

                        reqCtx.decoderPhase = this.nextState(reqCtx);
                        break;
                    }
                    // body
                    case READ_FIXED_LENGTH_CONTENT: {
                        accumulator = reqCtx.prepareInput(src);
                        HttpContent content = this.decodeFixedLengthContent(reqCtx, accumulator);
                        if (content == null) {
                            return ProtoStatus.Next;
                        }

                        this.offerRequestObject(context, dst, httpCtx, content, channelID, printLog);

                        reqCtx.decoderPhase = this.nextState(reqCtx);
                        break;
                    }
                    case READ_CHUNK_SIZE: {
                        reqCtx.finishInput(src);
                        reqCtx.releaseAccumulator();
                        accumulator = null;
                        if (!reqCtx.readChunkSize(src, this.maxHeaderSize)) {
                            return ProtoStatus.Next;
                        }

                        reqCtx.decoderPhase = this.nextState(reqCtx);
                        break;
                    }
                    case READ_CHUNKED_CONTENT: {
                        accumulator = reqCtx.prepareInput(src);
                        HttpContent content = this.decodeChunkedContent(reqCtx, accumulator);
                        if (content == null) {
                            return ProtoStatus.Next;
                        }

                        this.offerRequestObject(context, dst, httpCtx, content, channelID, printLog);

                        reqCtx.decoderPhase = this.nextState(reqCtx);
                        break;
                    }
                    case READ_CHUNK_DELIMITER: {
                        accumulator = reqCtx.prepareInput(src);
                        if (!reqCtx.readChunkDelimiter(accumulator)) {
                            return ProtoStatus.Next;
                        }

                        reqCtx.decoderPhase = this.nextState(reqCtx);
                        break;
                    }
                    // trailer
                    case READ_HEADER_TRAILER: {
                        if (accumulator != null) {
                            reqCtx.finishInput(src);
                            reqCtx.releaseAccumulator();
                            accumulator = null;
                        }
                        TrailerHttpHeaders trailers = decodeChunkTrailer(reqCtx, src);
                        if (trailers == null) {
                            return ProtoStatus.Next;
                        }

                        if (trailers.headerSize() > 0) {
                            this.offerRequestObject(context, dst, httpCtx, trailers, channelID, printLog);
                        } else {
                            trailers.release();
                        }
                        reqCtx.decoderPhase = this.nextState(reqCtx);
                        break;
                    }
                    // finish
                    case READ_END: {
                        if (reqCtx.emitEmptyEndContent) {
                            this.offerRequestObject(context, dst, httpCtx, HttpObjectUtils.newLastContent(), channelID, printLog);
                        }
                        httpCtx.completeRequest(reqCtx.upgrade);
                        boolean persistent = reqCtx.isPersistent();
                        httpCtx.req.reset();
                        reqCtx.finishInput(src);
                        if (httpCtx.isRequestTransparent()) {
                            return this.forwardTunnel(httpCtx, src, dst);
                        }

                        boolean hasInput = src.hasMore();
                        if (httpCtx.awaitConnectResponse(context, hasInput)) {
                            return ProtoStatus.Next;
                        }
                        if (!persistent || httpCtx.requestInputClosed) {
                            httpCtx.requestInputClosed = true;
                            reqCtx.releaseAccumulator();
                            src.skipMessage(src.queueSize());
                            return ProtoStatus.Next;
                        }
                        if (!hasInput) {
                            return ProtoStatus.Next;
                        }

                        break;
                    }
                    default:
                        return ProtoStatus.Next;
                }
            }
        } catch (HttpProtocolException error) {
            return this.deferRequestError(context, src, error);
        } finally {
            reqCtx.finishInput(src);
        }
    }

    private ProtoStatus deferRequestError(ProtoContext context, ProtoRcvQueue<ByteBuf> src, HttpProtocolException error) {
        HttpContextImpl httpContext = context.context(HttpContextImpl.class);
        long sequence = httpContext.requestErrorSequence();
        if (!httpContext.encodeResponses || sequence <= httpContext.publishedResponses()) {
            throw error;
        }

        // Preserve earlier requests and their responses before reporting a later parse failure.
        HttpContextImpl.RequestDecodeState state = httpContext.req;
        state.finishInput(src);
        state.releaseAndReset();
        state.failed = true;
        state.pendingError = error;
        state.pendingErrorSequence = sequence;
        state.responseReadContext = context;
        src.skipMessage(src.queueSize());
        return ProtoStatus.Next;
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<HttpObject> dst) throws Throwable {
        HttpContextImpl current = context.context(HttpContextImpl.class);
        if (!current.req.inputEnded) {
            return this.processMessage(context, current, src, dst);
        }

        ProtoStatus status = this.processMessage(context, current, src, dst);
        if (status != ProtoStatus.Next || !dst.hasSlot()) {
            return status;
        }

        HttpContextImpl httpCtx = context.context(HttpContextImpl.class);
        HttpContextImpl.RequestDecodeState state = httpCtx.req;
        if (httpCtx.awaitingConnectResponse()) {
            return ProtoStatus.Next;
        }
        boolean decodingHttp = !httpCtx.isRequestTransparent();
        if (decodingHttp && (src.hasMore() || state.decoderPhase != HttpContextImpl.DecodePhase.READ_INITIAL || state.hasPendingInitialBytes())) {
            return this.deferRequestError(context, src, new HttpProtocolException("Incomplete HTTP request at end of input"));
        }

        // A peer's half-close does not cancel requests already handed to the application.
        if (!src.hasMore() && state.pendingError == null) {
            if (httpCtx.responseMethod(false) == null) {
                context.fireEventRcv(SoInputCloseEvent.class, SoInputCloseEvent.INSTANCE);
            } else {
                state.responseReadContext = context;
            }
        }
        return ProtoStatus.Next;
    }

    /**
     * Releases pending state and makes malformed input terminal for this connection.
     */
    @Override
    public ProtoStatus onError(ProtoContext context, Throwable e, ProtoExceptionHolder eh) throws Throwable {
        if (e instanceof SoReadTimeoutException || HttpContextImpl.isModeSwitchRejected(e)) {
            return ProtoStatus.Next;
        }

        HttpContextImpl httpCtx = context.context(HttpContextImpl.class);
        if (httpCtx != null) {
            httpCtx.markInboundError(HttpContextImpl.InboundMessageType.REQUEST);
            httpCtx.req.releaseAndReset();
            httpCtx.req.failed = true;
        }

        long channelID = context.getChannel().getChannelId();
        if (context.getConfig().isPrintLog()) {
            logger.error("[HTTP-REQ] channel=" + channelID + " decoder error, request parsing stopped. cause=" + e.getClass().getSimpleName() + ": " + e.getMessage(), e);
        } else {
            logger.error("[HTTP-REQ] channel=" + channelID + " decoder error, request parsing stopped. cause=" + e.getClass().getSimpleName() + ": " + e.getMessage());
        }
        return ProtoStatus.Next;
    }

    @Override
    public void onClose(ProtoContext context) {
        HttpContextImpl httpCtx = context.context(HttpContextImpl.class);
        if (httpCtx != null) {
            httpCtx.req.releaseAndReset();
        }
    }

    private HttpContextImpl.DecodePhase nextState(HttpContextImpl.RequestDecodeState reqCtx) {
        switch (reqCtx.decoderPhase) {
            case READ_HEADER:
                if (!(reqCtx.currentHeaders instanceof LastHttpHeaders)) {
                    return HttpContextImpl.DecodePhase.READ_HEADER;
                }
                if (reqCtx.chunked) {
                    return HttpContextImpl.DecodePhase.READ_CHUNK_SIZE;
                }
                if (reqCtx.contentLength > 0) {
                    reqCtx.bytesRead = 0;
                    return HttpContextImpl.DecodePhase.READ_FIXED_LENGTH_CONTENT;
                }
                reqCtx.emitEmptyEndContent = true;
                return HttpContextImpl.DecodePhase.READ_END;
            case READ_FIXED_LENGTH_CONTENT:
                return reqCtx.bytesRead < reqCtx.contentLength ? HttpContextImpl.DecodePhase.READ_FIXED_LENGTH_CONTENT : endState(reqCtx, false);
            case READ_CHUNK_SIZE:
                if (!reqCtx.chunkSizeReady) {
                    return HttpContextImpl.DecodePhase.READ_CHUNK_SIZE;
                }
                reqCtx.chunkSizeReady = false;
                return reqCtx.currentChunkSize == 0 ? HttpContextImpl.DecodePhase.READ_HEADER_TRAILER : HttpContextImpl.DecodePhase.READ_CHUNKED_CONTENT;
            case READ_CHUNKED_CONTENT:
                return reqCtx.bytesRead < reqCtx.currentChunkSize ? HttpContextImpl.DecodePhase.READ_CHUNKED_CONTENT : HttpContextImpl.DecodePhase.READ_CHUNK_DELIMITER;
            case READ_CHUNK_DELIMITER:
                if (!reqCtx.chunkDelimiterReady) {
                    return HttpContextImpl.DecodePhase.READ_CHUNK_DELIMITER;
                }
                reqCtx.chunkDelimiterReady = false;
                return HttpContextImpl.DecodePhase.READ_CHUNK_SIZE;
            case READ_HEADER_TRAILER:
                return reqCtx.trailerComplete ? endState(reqCtx, true) : HttpContextImpl.DecodePhase.READ_HEADER_TRAILER;
            case READ_END:
            default:
                return HttpContextImpl.DecodePhase.READ_END;
        }
    }

    private HttpContextImpl.DecodePhase endState(HttpContextImpl.RequestDecodeState reqCtx, boolean emitEmptyEndContent) {
        reqCtx.emitEmptyEndContent = emitEmptyEndContent;
        return HttpContextImpl.DecodePhase.READ_END;
    }

    // line-part
    private HttpRequest decodeInitialLine(HttpContextImpl.RequestDecodeState reqCtx, ProtoRcvQueue<ByteBuf> src, long sequence) {
        while (true) {
            ByteBuf accumulator = reqCtx.scanner.readRequestLine(src, this.maxInitialLineLength);
            if (accumulator == null) {
                return null;
            }

            int lineFeedIndex = reqCtx.scanner.lineFeedIndex();

            boolean hasCarriageReturn = lineFeedIndex > 0 && accumulator.getUInt8(lineFeedIndex - 1) == '\r';
            int lineLength = hasCarriageReturn ? lineFeedIndex - 1 : lineFeedIndex;
            int consumedBytes = lineLength + (hasCarriageReturn ? 2 : 1);
            if (lineLength == 0) {
                if (++reqCtx.leadingEmptyLines > 8) {
                    throw new HttpBadRequestException("too many empty lines before the request line");
                }

                reqCtx.scanner.consumeFramingLine(accumulator, consumedBytes);
                continue;
            }
            reqCtx.leadingEmptyLines = 0;

            if (lineLength > this.maxInitialLineLength) {
                reqCtx.scanner.consumeFramingLine(accumulator, consumedBytes);
                throw new HttpInitialLineTooLongException("request line too long: " + lineLength + " > " + maxInitialLineLength, maxInitialLineLength, lineLength);
            }

            int firstSpace = accumulator.expect((byte) ' ', lineLength);
            if (firstSpace <= 0) {
                reqCtx.scanner.consumeFramingLine(accumulator, consumedBytes);
                throw new HttpBadRequestException("invalid request line");
            }

            int targetStart = firstSpace + 1;
            int checkedEnd = targetStart;
            if (targetStart < lineLength && accumulator.getByte(targetStart) == '/') {
                checkedEnd = HttpUriUtils.pathAndQueryEnd(accumulator, targetStart, lineLength);
            }
            // For other target forms, find the wire separator before validating the target against its method.
            int separator = checkedEnd;
            while (separator < lineLength && accumulator.getByte(separator) != ' ') {
                separator++;
            }
            boolean validOriginTarget = checkedEnd > targetStart && checkedEnd == separator;
            int secondSpace = separator == lineLength ? -1 : separator;
            boolean simple = secondSpace == -1 && firstSpace == 3 && resolveStandardMethod(accumulator, firstSpace) == HttpMethod.GET;
            if (simple) {
                secondSpace = lineLength;
            }
            if (secondSpace <= firstSpace + 1 || !simple && secondSpace >= lineLength - 1) {
                reqCtx.scanner.consumeFramingLine(accumulator, consumedBytes);
                throw new HttpBadRequestException("invalid request line");
            }

            try {
                HttpVersion version = simple ? HttpVersion.HTTP_0_9 : HttpVersion.parseHttp1(accumulator, secondSpace + 1, lineLength - secondSpace - 1);
                HttpMethod method = resolveStandardMethod(accumulator, firstSpace);
                if (method == null) {
                    try {
                        method = HttpMethod.valueOf(this.materializeAscii(accumulator, 0, firstSpace));
                    } catch (IllegalArgumentException e) {
                        throw new HttpBadRequestException("invalid request method", e);
                    }
                }
                if (!validOriginTarget || method == HttpMethod.CONNECT) {
                    HttpUriUtils.validateHttp1RequestTarget(accumulator, targetStart, secondSpace - targetStart, method);
                }
                String uri = this.materializeAscii(accumulator, targetStart, secondSpace - targetStart);
                reqCtx.currentMessage = new DecodedRequest(version, method, uri, sequence);
                reqCtx.currentMessageOwned = true;
                reqCtx.protocolVersion = version;
                reqCtx.contentLengthRequired = version == HttpVersion.HTTP_1_0 && HttpMethod.POST.equals(method);
                return reqCtx.currentMessage;
            } finally {
                reqCtx.scanner.consumeFramingLine(accumulator, consumedBytes);
            }
        }
    }

    private static HttpMethod resolveStandardMethod(ByteBuf line, int length) {
        for (HttpMethod method : STANDARD_METHODS) {
            String name = method.name();
            if (name.length() != length) {
                continue;
            }

            int index = 0;
            while (index < length && line.getUInt8(index) == name.charAt(index)) {
                index++;
            }
            if (index == length) {
                return method;
            }
        }
        return null;
    }

    static final class DecodedRequest extends DefaultHttpRequest {
        final long sequence;
        boolean abandoned;

        private DecodedRequest(HttpVersion version, HttpMethod method, String uri, long sequence) {
            super(version, method, uri);
            this.sequence = sequence;
        }
    }

    // header
    private HttpHeaders decodeHeaders(HttpContextImpl.RequestDecodeState reqCtx, ProtoRcvQueue<ByteBuf> src) {
        if (reqCtx.protocolVersion == HttpVersion.HTTP_0_9) {
            reqCtx.currentHeaders = HttpObjectUtils.newLastHeaders();
            reqCtx.currentHeadersOwned = true;
            reqCtx.contentLength = 0;
            return reqCtx.currentHeaders;
        }

        boolean endOfHeaders;
        try {
            endOfHeaders = reqCtx.scanner.scanHeaderLines(src, reqCtx, this.maxHeaderSize, reqCtx.protocolVersion == HttpVersion.HTTP_1_0, false, HttpRequestDecoder::decodeHeaderLine);
            if (endOfHeaders && reqCtx.protocolVersion == HttpVersion.HTTP_1_1 && !reqCtx.hostSeen) {
                throw new HttpBadRequestException("missing Host field in HTTP/1.1 request");
            }
            if (endOfHeaders && reqCtx.transferEncoding && !reqCtx.chunked) {
                throw new HttpBadRequestException("request transfer coding must end with chunked");
            }
            if (endOfHeaders && reqCtx.contentLengthRequired && reqCtx.contentLength < 0) {
                throw new HttpBadRequestException("missing Content-Length field in an inbound HTTP/1.0 POST request");
            }
        } catch (RuntimeException | Error e) {
            reqCtx.releaseHeaderEntries();
            throw e;
        }

        // The published header block takes ownership of the decoded entries.
        HeaderEntryStore headerEntries = reqCtx.headerEntries;
        reqCtx.headerEntries = null;

        if (headerEntries == null) {
            reqCtx.currentHeaders = endOfHeaders ? HttpObjectUtils.newLastHeaders() : null;
        } else {
            reqCtx.currentHeaders = endOfHeaders ? new DefaultLastHttpHeaders(headerEntries) : new DefaultHttpHeaders(headerEntries);
        }

        if (reqCtx.currentHeaders != null && reqCtx.currentMessage != null) {
            reqCtx.currentHeaders.streamId(reqCtx.currentMessage.streamId());
        }
        reqCtx.currentHeadersOwned = reqCtx.currentHeaders != null;

        return reqCtx.currentHeaders;
    }

    private ProtoStatus forwardTunnel(HttpContextImpl httpCtx, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<HttpObject> dst) {
        while (src.hasMore() && dst.hasSlot()) {
            ByteBuf message = src.takeMessage();
            if (message != null) {
                dst.offerMessage(HttpObjectUtils.wrapBytes(message, httpCtx.transparentStreamId()));
            }
        }
        return ProtoStatus.Next;
    }

    private static void decodeHeaderLine(HttpContextImpl.RequestDecodeState reqCtx, ByteBuf line, int nameStart, int nameLength, int valueStart, int valueLength) {
        // The framing field names have distinct wire lengths. Other names are still stored below.
        switch (nameLength) {
            case 17:
                if (HttpCharSequences.equalsIgnoreCase(line, nameStart, nameLength, HttpHeaderNames.TRANSFER_ENCODING)) {
                    reqCtx.readTransferEncoding(line, valueStart, valueLength);
                }
                break;
            case 14:
                if (HttpCharSequences.equalsIgnoreCase(line, nameStart, nameLength, HttpHeaderNames.CONTENT_LENGTH)) {
                    reqCtx.readContentLength(line, valueStart, valueLength);
                }
                break;
            case 4:
                if (HttpCharSequences.equalsIgnoreCase(line, nameStart, nameLength, HttpHeaderNames.HOST)) {
                    if (reqCtx.hostSeen) {
                        throw new HttpBadRequestException("multiple Host fields");
                    }

                    HttpUriUtils.validateHost(line, valueStart, valueLength);
                    reqCtx.hostSeen = true;
                }
                break;
            case 7:
                if (HttpCharSequences.equalsIgnoreCase(line, nameStart, nameLength, HttpHeaderNames.UPGRADE)) {
                    reqCtx.readUpgrade(line, valueStart, valueLength, true);
                }
                break;
            case 10:
                if (HttpCharSequences.equalsIgnoreCase(line, nameStart, nameLength, HttpHeaderNames.CONNECTION)) {
                    reqCtx.readConnection(line, valueStart, valueLength, false);
                }
                break;
            case 6:
                if (HttpCharSequences.equalsIgnoreCase(line, nameStart, nameLength, HttpHeaderNames.EXPECT)) {
                    reqCtx.expectContinue |= HttpCharSequences.containsTokenIgnoreCase(line, valueStart, valueLength, "100-continue");
                }
                break;
        }

        if (reqCtx.headerEntries == null) {
            reqCtx.headerEntries = new HeaderEntryStore(4);
        }
        reqCtx.headerEntries.addDecoded(line, nameStart, nameLength, valueStart, valueLength);
    }

    // body
    private HttpContent decodeFixedLengthContent(HttpContextImpl.RequestDecodeState reqCtx, ByteBuf accumulator) {
        int readable = accumulator.readableBytes();
        long remaining = reqCtx.contentLength - reqCtx.bytesRead;
        int toRead = (int) Math.min(Math.min(remaining, readable), this.maxChunkSize);

        if (toRead > 0) {
            ByteBuf content = accumulator.slice(0, toRead);
            accumulator.skipReadableBytes(toRead);
            HttpContextImpl.DecodeState.markReaderDeferred(accumulator);
            reqCtx.bytesRead += toRead;

            remaining = reqCtx.contentLength - reqCtx.bytesRead;
            if (remaining == 0) {
                return HttpObjectUtils.newLastContent(content);
            } else {
                return HttpObjectUtils.newContent(content);
            }
        } else {
            return null;
        }
    }

    private HttpContent decodeChunkedContent(HttpContextImpl.RequestDecodeState reqCtx, ByteBuf accumulator) {
        int readable = accumulator.readableBytes();
        long remaining = reqCtx.currentChunkSize - reqCtx.bytesRead;
        int toRead = (int) Math.min(Math.min(remaining, readable), maxChunkSize);

        if (toRead > 0) {
            ByteBuf content = accumulator.slice(0, toRead);
            accumulator.skipReadableBytes(toRead);
            HttpContextImpl.DecodeState.markReaderDeferred(accumulator);
            reqCtx.bytesRead += toRead;
            return HttpObjectUtils.newContent(content);
        }

        return null;
    }

    // trailer
    private TrailerHttpHeaders decodeChunkTrailer(HttpContextImpl.RequestDecodeState reqCtx, ProtoRcvQueue<ByteBuf> src) {
        if (!reqCtx.currentHeadersTrailer) {
            reqCtx.currentHeaders = HttpObjectUtils.newTrailers();
            reqCtx.currentHeadersOwned = true;
            reqCtx.currentHeadersTrailer = true;
        }
        boolean complete = reqCtx.scanner.scanHeaderLines(src, reqCtx, this.maxHeaderSize, reqCtx.protocolVersion == HttpVersion.HTTP_1_0, true, (state, line, nameStart, nameLength, valueStart, valueLength) -> {
            HttpHeaderUtils.validateInboundFramingTrailers(line, nameStart, nameLength);
            state.currentHeaders.addDecodedHeader(line, nameStart, nameLength, valueStart, valueLength);
        });
        if (!complete) {
            return null;
        }

        DefaultTrailerHttpHeaders trailers = (DefaultTrailerHttpHeaders) reqCtx.currentHeaders;
        if (reqCtx.currentMessage != null) {
            trailers.streamId(reqCtx.currentMessage.streamId());
        }
        reqCtx.currentHeaders = null;
        reqCtx.currentHeadersOwned = false;
        reqCtx.currentHeadersTrailer = false;
        reqCtx.trailerComplete = true;
        return trailers;
    }

    private void offerRequestObject(ProtoContext context, ProtoSndQueue<HttpObject> dst, HttpContextImpl httpCtx, HttpObject httpObject, long channelID, boolean printLog) throws ProtoFullException {
        HttpContextImpl.RequestDecodeState reqCtx = httpCtx.req;
        long packetSequence = ++reqCtx.packetSequence;
        if (printLog) {
            logger.info("[HTTP-REQ] channel=" + channelID + " packet=" + packetSequence + " type=" + packetType(httpObject) + " " + packetSummary(reqCtx, httpObject));
        }
        if (httpObject instanceof HttpRequest) {
            httpCtx.recordRequest((HttpRequest) httpObject, false);
            HttpVersion version = ((HttpRequest) httpObject).protocolVersion();
            context.context(HttpVersion.class, version);
            context.context(HttpScope.class, HttpScope.CONNECTION);
        }

        boolean offered = dst.offerMessage(httpObject);
        if (httpObject == reqCtx.currentMessage) {
            reqCtx.currentMessageOwned = false;
        }
        if (httpObject == reqCtx.currentHeaders) {
            reqCtx.currentHeadersOwned = false;
        }
        if (!offered) {
            httpObject.release();
            throw ProtoFullException.INSTANCE;
        }

        if (httpObject instanceof LastHttpContent) {
            reqCtx.messageComplete = true;
        }
    }

    // utils

    private String materializeAscii(ByteBuf source, int offset, int length) {
        return length == 0 ? "" : source.getString(offset, length, StandardCharsets.US_ASCII);
    }

    private static String packetType(HttpObject httpObject) {
        if (httpObject instanceof HttpRequest) {
            return "request-line";
        }
        if (httpObject instanceof TrailerHttpHeaders) {
            return "trailer";
        }
        if (httpObject instanceof LastHttpHeaders) {
            return "headers-end";
        }
        if (httpObject instanceof HttpHeaders) {
            return "headers";
        }
        if (httpObject instanceof LastHttpContent) {
            return "last-content";
        }
        if (httpObject instanceof HttpContent) {
            return "content";
        }

        return httpObject.getClass().getSimpleName();
    }

    private static String packetSummary(HttpContextImpl.RequestDecodeState reqCtx, HttpObject httpObject) {
        String requestSummary = requestSummary(reqCtx.currentMessage);
        if (httpObject instanceof HttpRequest request) {
            return "method=" + request.method() + " uri=" + request.uri() + " version=" + request.protocolVersion().text();
        }
        if (httpObject instanceof TrailerHttpHeaders trailers) {
            return requestSummary + " trailerCount=" + trailers.headerSize();
        }
        if (httpObject instanceof HttpHeaders headers) {
            return requestSummary + " headerCount=" + headers.headerSize() + " end=" + (httpObject instanceof LastHttpHeaders);
        }
        if (httpObject instanceof HttpContent content) {
            int readableBytes = content.content() == null ? 0 : content.content().readableBytes();
            return requestSummary + " bytes=" + readableBytes + " end=" + (httpObject instanceof LastHttpContent);
        }

        return requestSummary + " object=" + httpObject;
    }

    private static String requestSummary(HttpRequest request) {
        if (request == null) {
            return "request=<none>";
        }
        return "request=" + request.method() + " " + request.uri();
    }
}
