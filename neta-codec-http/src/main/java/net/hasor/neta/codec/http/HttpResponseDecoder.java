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

/**
 * Decodes inbound socket bytes into staged HTTP/1.x response objects.
 * <p>
 * This decoder is the client-side counterpart of {@link HttpRequestDecoder}. It parses the status
 * line, header fields, and body framing, then emits a staged stream of {@link HttpObject}
 * instances for downstream processing.
 * <p>
 * A single response typically appears downstream as an ordered object stream:
 * <pre>
 * [HttpResponse] -> [HttpHeaders]* -> [LastHttpHeaders] -> [HttpContent]* -> [TrailerHttpHeaders]* -> [LastHttpContent]
 * </pre>
 * Here {@code *} means the segment may appear zero or more times. If the initial header block is
 * complete in one pass, {@link LastHttpHeaders} is emitted directly. If the message has no
 * trailers, that segment is omitted. For close-delimited responses, the final
 * {@link LastHttpContent} is emitted only after normal end-of-input, not on local close or error.
 * <p>
 * Typical usage:
 * <pre>
 * ctx.addLastDecoder("http-resp", new HttpResponseDecoder());
 * ctx.addLast("handler", responseHandler);
 * </pre>
 * <p>
 * Pipeline view:
 * <pre>
 * socket bytes
 * -> HttpResponseDecoder
 * -> HttpResponse + HttpHeaders + HttpContent ...
 * -> business handler
 * </pre>
 * <p>
 * When transparent mode is enabled, the decoder stops interpreting HTTP syntax and forwards the
 * raw payload wrapped as {@link HttpByteBuf}. The same behavior applies to client-side protocol
 * upgrade scenarios.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-02-18
 */
public class HttpResponseDecoder implements ProtoHandler<ByteBuf, HttpObject> {
    private static final Logger  logger                          = Logger.getLogger(HttpResponseDecoder.class);
    private static final int     DEFAULT_MAX_INITIAL_LINE_LENGTH = 8192;
    private static final int     DEFAULT_MAX_HEADER_SIZE         = 8192;
    private static final int     DEFAULT_MAX_CHUNK_SIZE          = 8192;
    private final        boolean closeOutputAfterResponse;
    private final        int     maxInitialLineLength;
    private final        int     maxHeaderSize;
    private final        int     maxChunkSize;

    /**
     * Creates a response decoder with the default limits.
     */
    public HttpResponseDecoder() {
        this(true);
    }

    HttpResponseDecoder(boolean closeOutputAfterResponse) {
        this(DEFAULT_MAX_INITIAL_LINE_LENGTH, DEFAULT_MAX_HEADER_SIZE, DEFAULT_MAX_CHUNK_SIZE, closeOutputAfterResponse);
    }

    /**
     * Creates a response decoder with explicit limits.
     * @param maxInitialLineLength the maximum length of the status line
     * @param maxHeaderSize the maximum total size allowed for all header fields
     * @param maxChunkSize the maximum output size of each content chunk
     */
    public HttpResponseDecoder(int maxInitialLineLength, int maxHeaderSize, int maxChunkSize) {
        this(maxInitialLineLength, maxHeaderSize, maxChunkSize, true);
    }

    HttpResponseDecoder(int maxInitialLineLength, int maxHeaderSize, int maxChunkSize, boolean closeOutputAfterResponse) {
        if (maxInitialLineLength <= 0) {
            throw new IllegalArgumentException("maxInitialLineLength must be positive");
        }
        if (maxHeaderSize <= 0) {
            throw new IllegalArgumentException("maxHeaderSize must be positive");
        }
        if (maxChunkSize <= 0) {
            throw new IllegalArgumentException("maxChunkSize must be positive");
        }

        this.closeOutputAfterResponse = closeOutputAfterResponse;
        this.maxInitialLineLength = maxInitialLineLength;
        this.maxHeaderSize = maxHeaderSize;
        this.maxChunkSize = maxChunkSize;
    }

    /**
     * Initializes the response decoder context.
     */
    @Override
    public void onInit(String name, int poolSize, ProtoContext context) {
        HttpContextImpl state = context.context(HttpContextImpl.class);
        if (state == null) {
            state = new HttpContextImpl().attach(context);
        }
        state.decodeResponses = true;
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
            context.context(HttpContextImpl.class).resp.inputEnded = true;
            return false;
        }
        if (event.getEventType() != HttpThroughEvent.class) {
            return true;
        }

        HttpThroughEvent modeEvent = (HttpThroughEvent) event.getData();
        HttpContextImpl httpCtx = context.context(HttpContextImpl.class);
        boolean changed = httpCtx.switchTransparentMode(modeEvent.isEnabled(), modeEvent.streamId());
        if (context.getConfig().isPrintLog()) {
            long channelId = context.getChannel().getChannelId();
            logger.info("[HTTP-RESP] channel=" + channelId + " transparent-mode=" + modeEvent.isEnabled() + (changed ? "" : " (unchanged)"));
        }
        return true;
    }

    /**
     * Decodes the inbound byte stream into a sequence of response objects.
     */
    private ProtoStatus processMessage(ProtoContext context, HttpContextImpl httpCtx, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<HttpObject> dst) throws Throwable {
        if (httpCtx.responseInputClosed) {
            src.skipMessage(src.queueSize());
            context.fireEventRcv(SoInputCloseEvent.class, SoInputCloseEvent.INSTANCE);
            return ProtoStatus.Next;
        }
        if (httpCtx.resp.failed) {
            src.skipMessage(src.queueSize());
            return ProtoStatus.Abort;
        }
        if (httpCtx.isTransparentMode()) {
            return this.forwardTunnel(httpCtx, src, dst);
        }

        boolean printLog = context.getConfig().isPrintLog();
        long channelID = context.getChannel().getChannelId();
        HttpContextImpl.ResponseDecodeState respCtx = httpCtx.resp;
        ByteBuf accumulator = null;

        try {
            while (true) {
                if (!dst.hasSlot()) {
                    // Let downstream drain its queue; its writable callback resumes this decoder.
                    return ProtoStatus.Next;
                }
                switch (respCtx.decoderPhase) {
                    // response
                    case READ_INITIAL: {
                        respCtx.finishInput(src);
                        respCtx.releaseAccumulator();
                        accumulator = null;
                        HttpResponse responseLine = this.decodeStatusLine(src, respCtx, httpCtx);
                        if (responseLine == null) {
                            return ProtoStatus.Next;
                        }

                        respCtx.decoderPhase = HttpContextImpl.DecodePhase.READ_HEADER;
                        this.offerResponseObject(context, dst, respCtx, responseLine, channelID, printLog);

                        break;
                    }
                    // header
                    case READ_HEADER: {
                        if (accumulator != null) {
                            respCtx.finishInput(src);
                            respCtx.releaseAccumulator();
                            accumulator = null;
                        }

                        HttpHeaders headers = this.decodeHeaders(respCtx, src);
                        if (headers == null) {
                            return ProtoStatus.Next;
                        }

                        if (headers instanceof LastHttpHeaders) {
                            if (respCtx.status.code() == 101) {
                                httpCtx.validateUpgrade(respCtx, true);
                            }
                            httpCtx.receivedResponseHeaders(respCtx);
                        }
                        this.offerResponseObject(context, dst, respCtx, headers, channelID, printLog);
                        if (headers instanceof LastHttpHeaders) {
                            if (respCtx.bodyForbidden) {
                                respCtx.decoderPhase = HttpContextImpl.DecodePhase.READ_END;
                            } else {
                                respCtx.beginBody(HttpContextImpl.DecodePhase.READ_VARIABLE_LENGTH_CONTENT);
                            }
                        }
                        break;
                    }
                    // body
                    case READ_CHUNKED_CONTENT:
                    case READ_FIXED_LENGTH_CONTENT: {
                        accumulator = respCtx.prepareInput(src);
                        HttpContent content = respCtx.readContent(accumulator, this.maxChunkSize);
                        if (content == null) {
                            return ProtoStatus.Next;
                        }

                        this.offerResponseObject(context, dst, respCtx, content, channelID, printLog);
                        break;
                    }
                    case READ_VARIABLE_LENGTH_CONTENT: {
                        ByteBuf statusPrefix = respCtx.statusPrefix();
                        if (respCtx.protocolVersion == HttpVersion.HTTP_0_9 && statusPrefix != null) {
                            HttpContent prefix = this.decodeVariableLengthContent(statusPrefix);
                            if (statusPrefix.readableBytes() == 0) {
                                respCtx.releaseStatusPrefix();
                            }
                            if (prefix != null) {
                                this.offerResponseObject(context, dst, respCtx, prefix, channelID, printLog);
                                break;
                            }
                        }
                        accumulator = respCtx.prepareInput(src);
                        // Close-delimited body has no in-band terminator, so we stay in this state
                        // and keep draining bytes until the peer closes the connection.
                        HttpContent content = this.decodeVariableLengthContent(accumulator);
                        if (content == null) {
                            return ProtoStatus.Next;
                        }

                        this.offerResponseObject(context, dst, respCtx, content, channelID, printLog);
                        break;
                    }
                    case READ_CHUNK_SIZE: {
                        respCtx.finishInput(src);
                        respCtx.releaseAccumulator();
                        accumulator = null;
                        if (!respCtx.readChunkSize(src, this.maxHeaderSize)) {
                            return ProtoStatus.Next;
                        }
                        break;
                    }
                    case READ_CHUNK_DELIMITER: {
                        accumulator = respCtx.prepareInput(src);
                        if (!respCtx.readChunkDelimiter(accumulator)) {
                            return ProtoStatus.Next;
                        }
                        break;
                    }
                    // trailer
                    case READ_HEADER_TRAILER: {
                        if (accumulator != null) {
                            respCtx.finishInput(src);
                            respCtx.releaseAccumulator();
                            accumulator = null;
                        }

                        TrailerHttpHeaders trailers = respCtx.readTrailers(src, this.maxHeaderSize, true);
                        if (trailers == null) {
                            return ProtoStatus.Next;
                        }

                        if (trailers.headerSize() > 0) {
                            this.offerResponseObject(context, dst, respCtx, trailers, channelID, printLog);
                        } else {
                            trailers.release();
                        }

                        respCtx.decoderPhase = HttpContextImpl.DecodePhase.READ_END;
                        break;
                    }
                    // finish
                    case READ_END: {
                        if (!respCtx.messageComplete) {
                            this.offerResponseObject(context, dst, respCtx, HttpObjectUtils.newLastContent(), channelID, printLog);
                        }
                        boolean tunnel = respCtx.tunnel;
                        boolean switching = respCtx.status.code() == 101;
                        boolean close = !respCtx.status.isInterim() && httpCtx.responseClosesConnection(true);
                        Http1Upgrade upgrade = switching ? httpCtx.responseUpgrade(true) : null;
                        if (!respCtx.status.isInterim()) {
                            httpCtx.completeResponse(true);
                        }
                        httpCtx.resp.reset();
                        respCtx.finishInput(src);
                        if (tunnel || switching) {
                            if (switching) {
                                httpCtx.enterUpgrade(upgrade);
                            } else {
                                httpCtx.enterTunnel();
                            }
                            return this.forwardTunnel(httpCtx, src, dst);
                        }
                        if (close) {
                            httpCtx.responseInputClosed = true;
                            respCtx.releaseAccumulator();
                            src.skipMessage(src.queueSize());
                            // HTTP persistence ended in both directions. Keep buffered response
                            // input alive until downstream consumers finish it.
                            if (this.closeOutputAfterResponse) {
                                context.getChannel().shutdownOutput();
                            }
                            context.fireEventRcv(SoInputCloseEvent.class, SoInputCloseEvent.INSTANCE);
                            return ProtoStatus.Next;
                        }
                        if (!src.hasMore()) {
                            return ProtoStatus.Next;
                        }
                        break;
                    }
                    default:
                        return ProtoStatus.Next;
                }
            }
        } finally {
            respCtx.finishInput(src);
        }
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<HttpObject> dst) throws Throwable {
        HttpContextImpl current = context.context(HttpContextImpl.class);
        if (!current.resp.inputEnded) {
            return this.processMessage(context, current, src, dst);
        }

        ProtoStatus status = this.processMessage(context, current, src, dst);
        if (status != ProtoStatus.Next || !dst.hasSlot()) {
            return status;
        }

        HttpContextImpl httpCtx = context.context(HttpContextImpl.class);
        if (httpCtx.isTransparentMode()) {
            if (!src.hasMore()) {
                context.fireEventRcv(SoInputCloseEvent.class, SoInputCloseEvent.INSTANCE);
            }
            return ProtoStatus.Next;
        }

        HttpContextImpl.ResponseDecodeState state = httpCtx.resp;
        if (state.decoderPhase == HttpContextImpl.DecodePhase.READ_VARIABLE_LENGTH_CONTENT && !src.hasMore()) {
            state.decoderPhase = HttpContextImpl.DecodePhase.READ_END;
            this.processMessage(context, httpCtx, src, dst);
            if (!dst.hasSlot()) {
                return ProtoStatus.Next;
            }
        }
        // Wire data or a partially decoded response.
        if (src.hasMore() || state.decoderPhase != HttpContextImpl.DecodePhase.READ_INITIAL || state.hasPendingInitialBytes() ||
                // An outstanding request also requires a response.
                httpCtx.responseMethod(true) != null) {
            throw new HttpProtocolException("Incomplete HTTP response at end of input");
        }

        context.fireEventRcv(SoInputCloseEvent.class, SoInputCloseEvent.INSTANCE);
        return ProtoStatus.Next;
    }

    private ProtoStatus forwardTunnel(HttpContextImpl httpCtx, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<HttpObject> dst) {
        while (src.hasMore() && dst.hasSlot()) {
            ByteBuf msg = src.takeMessage();
            if (msg != null) {
                dst.offerMessage(HttpObjectUtils.wrapBytes(msg, httpCtx.transparentStreamId()));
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
            httpCtx.markInboundError(HttpContextImpl.InboundMessageType.RESPONSE);
            httpCtx.resp.releaseAndReset();
            httpCtx.resp.failed = true;
        }
        if (e instanceof HttpProtocolException) {
            context.getChannel().close();
        }

        if (context.getConfig().isPrintLog()) {
            long channelID = context.getChannel().getChannelId();
            logger.warn("[HTTP-RESP] channel=" + channelID + " decoder error, response parsing stopped. cause=" + e.getClass().getSimpleName() + ": " + e.getMessage(), e);
        }
        return ProtoStatus.Next;
    }

    @Override
    public void onClose(ProtoContext context) {
        HttpContextImpl httpCtx = context.context(HttpContextImpl.class);
        if (httpCtx != null) {
            httpCtx.resp.releaseAndReset();
            httpCtx.clearRequests();
        }
    }

    // status-line
    private HttpResponse decodeStatusLine(ProtoRcvQueue<ByteBuf> src, HttpContextImpl.ResponseDecodeState respCtx, HttpContextImpl httpCtx) {
        HttpVersion requestVersion = httpCtx.sentRequestVersion();
        if (HttpVersion.HTTP_0_9.equals(requestVersion)) {
            return src.hasMore() || respCtx.inputEnded ? this.simpleResponse(respCtx, httpCtx) : null;
        }

        if (HttpVersion.HTTP_1_0.equals(requestVersion) && respCtx.statusPrefixState != 13) {
            this.recognizeStatusPrefix(src, respCtx);
            if (respCtx.statusPrefixState == -1 || respCtx.inputEnded && respCtx.statusPrefixState != 13) {
                return this.simpleResponse(respCtx, httpCtx);
            }
            if (respCtx.statusPrefixState != 13) {
                return null;
            }
            respCtx.startStatusLine();
        }
        while (true) {
            ByteBuf accumulator = respCtx.scanner.readResponseLine(src, this.maxInitialLineLength);
            if (accumulator == null) {
                return null;
            }

            int lineFeedIndex = respCtx.scanner.lineFeedIndex();

            boolean hasCarriageReturn = lineFeedIndex > 0 && accumulator.getUInt8(lineFeedIndex - 1) == '\r';
            int lineLength = hasCarriageReturn ? lineFeedIndex - 1 : lineFeedIndex;
            int consumedBytes = lineLength + (hasCarriageReturn ? 2 : 1);
            if (lineLength == 0) {
                if (++respCtx.leadingEmptyLines > 8) {
                    throw new HttpBadRequestException("too many empty lines before the status line");
                }

                respCtx.scanner.consumeFramingLine(accumulator, consumedBytes);
                continue;
            }
            respCtx.leadingEmptyLines = 0;

            if (lineLength > this.maxInitialLineLength) {
                respCtx.scanner.consumeFramingLine(accumulator, consumedBytes);
                throw new HttpInitialLineTooLongException("status line too long: " + lineLength + " > " + maxInitialLineLength, maxInitialLineLength, lineLength);
            }

            try {
                int versionLength = lineLength >= 13 && accumulator.getByte(8) == ' ' ? 8 : accumulator.expect((byte) ' ', lineLength);
                int statusCodeEnd = versionLength + 4;
                if (versionLength < 8 || statusCodeEnd > lineLength) {
                    throw new HttpBadRequestException("invalid status line separators");
                }

                HttpVersion version = HttpVersion.parseHttp1(accumulator, 0, versionLength);
                int statusCode = 0;

                for (int i = versionLength + 1; i < statusCodeEnd; i++) {
                    int digit = accumulator.getByte(i) - '0';
                    if (digit < 0 || digit > 9) {
                        throw new HttpBadRequestException("invalid status code");
                    }
                    statusCode = statusCode * 10 + digit;
                }
                if (statusCode < 100) {
                    // RFC 9110 §15 treats an invalid three-digit status as a final server error.
                    statusCode = HttpStatus.INTERNAL_SERVER_ERROR.code();
                }

                // RFC 9112 Section 4: the reason phrase is optional, a response line without the
                // second SP (e.g. "HTTP/1.1 200\r\n") is valid.
                int reasonOffset;
                if (statusCodeEnd == lineLength) {
                    reasonOffset = lineLength;
                } else if (accumulator.getByte(statusCodeEnd) == ' ') {
                    reasonOffset = statusCodeEnd + 1;
                } else {
                    throw new HttpBadRequestException("invalid status line separators");
                }

                for (int i = reasonOffset; i < lineLength; i++) {
                    int value = accumulator.getUInt8(i);
                    if ((value < 32 && value != '\t') || value == 127) {
                        throw new HttpBadRequestException("invalid status reason octet");
                    }
                }
                HttpStatus status = this.resolveHttpStatus(accumulator, statusCode, reasonOffset, lineLength - reasonOffset);
                HttpMethod method = httpCtx.responseMethod(true);
                if (httpCtx.encodeRequests && method == null) {
                    throw new HttpBadRequestException("response received without an outstanding request");
                }

                respCtx.bodyForbidden = status.forbidsResponseBody(method);
                respCtx.status = status;
                respCtx.tunnel = status.opensConnectTunnel(method);
                if (statusCode == 100) {
                    httpCtx.continueResponse(true);
                }
                respCtx.currentMessage = new DecodedResponse(version, status, respCtx.bodyForbidden);
                respCtx.currentMessageOwned = true;
                respCtx.protocolVersion = version;
                return respCtx.currentMessage;
            } finally {
                respCtx.scanner.consumeFramingLine(accumulator, consumedBytes);
            }
        }
    }

    static final class DecodedResponse extends DefaultHttpResponse {
        boolean abandoned;

        private DecodedResponse(HttpVersion version, HttpStatus status, boolean bodyForbidden) {
            super(version, status, bodyForbidden);
        }
    }

    private HttpResponse simpleResponse(HttpContextImpl.ResponseDecodeState state, HttpContextImpl httpCtx) {
        // Local encode failure can close TLS with an empty EOF; it is not a successful peer reply.
        if (httpCtx.reqEnc.failed) {
            throw new HttpProtocolException("Cannot interpret a simple response after request encoding failed");
        }

        state.currentMessage = new DecodedResponse(HttpVersion.HTTP_0_9, HttpStatus.OK, false);
        state.currentMessageOwned = true;
        state.status = HttpStatus.OK;
        state.protocolVersion = HttpVersion.HTTP_0_9;
        return state.currentMessage;
    }

    // RFC 1945 section 6: only a complete version + three-digit status prefix selects Full-Response.
    // Preserve an ambiguous prefix in the bounded line buffer; it becomes body data on mismatch/EOF.
    private void recognizeStatusPrefix(ProtoRcvQueue<ByteBuf> src, HttpContextImpl.ResponseDecodeState state) {
        while (src.hasMore() && state.statusPrefixState >= 0 && state.statusPrefixState < 13) {
            ByteBuf input = src.peekMessage();
            if (input == null || input.readableBytes() == 0) {
                src.skipMessage(1);
                continue;
            }

            int value = input.getUInt8(0);
            int phase = state.statusPrefixState;
            boolean digit = value >= '0' && value <= '9';
            int next;
            if (phase < 5) {
                next = value == "HTTP/".charAt(phase) ? phase + 1 : -1;
            } else if (phase == 5 || phase == 7 || phase >= 9 && phase <= 11) {
                next = digit ? phase + 1 : -1;
            } else if (phase == 6) {
                next = digit ? 6 : value == '.' ? 7 : -1;
            } else if (phase == 8) {
                next = digit ? 8 : value == ' ' ? 9 : -1;
            } else {
                next = value == ' ' ? 13 : -1;
            }
            if (next == -1) {
                state.statusPrefixState = -1;
                return;
            }

            state.appendStatusPrefix(value, this.maxInitialLineLength);
            input.skipReadableBytes(1);
            HttpContextImpl.DecodeState.markReaderDeferred(input);
            state.statusPrefixState = next;
        }
    }

    // header
    private HttpHeaders decodeHeaders(HttpContextImpl.ResponseDecodeState respCtx, ProtoRcvQueue<ByteBuf> src) {
        if (respCtx.protocolVersion == HttpVersion.HTTP_0_9) {
            respCtx.pendingHeaders = HttpObjectUtils.newLastHeaders();
            return respCtx.pendingHeaders;
        }

        boolean endOfHeaders;
        try {
            endOfHeaders = respCtx.scanner.scanHeaderLines(src, respCtx, this.maxHeaderSize, true, false, HttpResponseDecoder::decodeHeaderLine);
        } catch (RuntimeException | Error e) {
            respCtx.releaseHeaderEntries();
            throw e;
        }

        return respCtx.takeHeaderEntries(endOfHeaders);
    }

    private static void decodeHeaderLine(HttpContextImpl.ResponseDecodeState respCtx, ByteBuf line, int nameStart, int nameLength, int valueStart, int valueLength) {
        // The framing field names have distinct wire lengths. Other names are still stored below.
        switch (nameLength) {
            case 17: {
                // HTTP/1.0 cannot carry Transfer-Encoding, including on a response without content.
                boolean invalidHttp10Framing = respCtx.protocolVersion == HttpVersion.HTTP_1_0 && !respCtx.tunnel;
                if ((!respCtx.bodyForbidden || invalidHttp10Framing) && HttpCharSequences.equalsIgnoreCase(line, nameStart, nameLength, HttpHeaderNames.TRANSFER_ENCODING)) {
                    respCtx.readTransferEncoding(line, valueStart, valueLength);
                }
                break;
            }
            case 14:
                if (!respCtx.bodyForbidden && HttpCharSequences.equalsIgnoreCase(line, nameStart, nameLength, HttpHeaderNames.CONTENT_LENGTH)) {
                    respCtx.readContentLength(line, valueStart, valueLength);
                }
                break;
            case 7:
                if (respCtx.status.code() == 101 && HttpCharSequences.equalsIgnoreCase(line, nameStart, nameLength, HttpHeaderNames.UPGRADE)) {
                    respCtx.readUpgrade(line, valueStart, valueLength, true);
                }
                break;
            case 10:
                if (HttpCharSequences.equalsIgnoreCase(line, nameStart, nameLength, HttpHeaderNames.CONNECTION)) {
                    respCtx.readConnection(line, valueStart, valueLength, false);
                }
                break;
        }

        if (respCtx.headerEntries == null) {
            respCtx.headerEntries = new HeaderEntryStore(4);
        }
        respCtx.headerEntries.addDecoded(line, nameStart, nameLength, valueStart, valueLength);
    }

    // body
    private HttpContent decodeVariableLengthContent(ByteBuf accumulator) {
        int readable = accumulator.readableBytes();
        if (readable == 0) {
            return null;
        }

        int toRead = Math.min(readable, maxChunkSize);
        ByteBuf content = accumulator.slice(0, toRead);
        accumulator.skipReadableBytes(toRead);
        HttpContextImpl.DecodeState.markReaderDeferred(accumulator);
        return HttpObjectUtils.newContent(content);
    }

    private void offerResponseObject(ProtoContext context, ProtoSndQueue<HttpObject> dst, HttpContextImpl.ResponseDecodeState respCtx, HttpObject httpObject, long channelID, boolean printLog) throws ProtoFullException {
        long packetSequence = ++respCtx.packetSequence;
        if (printLog) {
            logger.info("[HTTP-RESP] channel=" + channelID + " packet=" + packetSequence + " type=" + packetType(httpObject) + " " + packetSummary(respCtx, httpObject));
        }

        if (httpObject instanceof HttpResponse) {
            HttpVersion version = ((HttpResponse) httpObject).protocolVersion();
            context.context(HttpVersion.class, version);
            context.context(HttpScope.class, HttpScope.CONNECTION);
        }

        respCtx.offer(dst, httpObject);
    }

    // utils
    private HttpStatus resolveHttpStatus(ByteBuf line, int statusCode, int reasonOffset, int reasonLength) {
        if (reasonLength == 0) {
            return HttpStatus.valueOf(statusCode, "");
        }

        HttpStatus known = HttpStatus.valueOf(statusCode);
        if (known.code() == statusCode && matchesAscii(line, reasonOffset, reasonLength, known.reasonPhrase())) {
            return known;
        }

        return HttpStatus.valueOf(statusCode, line.getString(reasonOffset, reasonLength, java.nio.charset.StandardCharsets.ISO_8859_1));
    }

    private static boolean matchesAscii(ByteBuf source, int offset, int length, CharSequence expected) {
        if (expected == null || length != expected.length()) {
            return false;
        }

        for (int i = 0; i < length; i++) {
            if ((char) (source.getByte(offset + i) & 0xFF) != expected.charAt(i)) {
                return false;
            }
        }

        return true;
    }

    private static String packetType(HttpObject httpObject) {
        if (httpObject instanceof HttpResponse) {
            return "status-line";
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

    private static String packetSummary(HttpContextImpl.ResponseDecodeState respCtx, HttpObject httpObject) {
        String responseSummary = responseSummary(respCtx.currentMessage);
        if (httpObject instanceof HttpResponse response) {
            return "version=" + response.protocolVersion().text() + " status=" + response.statusText() + " reason=" + response.reasonText();
        }
        if (httpObject instanceof TrailerHttpHeaders trailers) {
            return responseSummary + " trailerCount=" + trailers.headerSize();
        }
        if (httpObject instanceof HttpHeaders headers) {
            return responseSummary + " headerCount=" + headers.headerSize() + " end=" + (httpObject instanceof LastHttpHeaders);
        }
        if (httpObject instanceof HttpContent content) {
            int readableBytes = content.content() == null ? 0 : content.content().readableBytes();
            return responseSummary + " bytes=" + readableBytes + " end=" + (httpObject instanceof LastHttpContent);
        }

        return responseSummary + " object=" + httpObject;
    }

    private static String responseSummary(HttpResponse response) {
        if (response == null) {
            return "response=<none>";
        }
        return "response=" + response.statusText() + ' ' + response.reasonText();
    }
}
