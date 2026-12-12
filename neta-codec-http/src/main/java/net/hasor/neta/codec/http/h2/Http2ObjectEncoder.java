/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.nio.charset.StandardCharsets;
import java.util.*;
import net.hasor.cobble.CollectionUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslContextBasic;

/**
 * Encodes staged {@link HttpObject} instances and HTTP/2 events into wire-level {@link Http2Frame} objects.
 * <p>
 * This encoder implements the send-side message-layer state machine of HTTP/2. It typically sits in
 * front of {@link Http2FrameEncoder}, receiving upstream request objects, response objects, content
 * objects, and HTTP/2 control events, then converting them into HEADERS, DATA, SETTINGS, PING,
 * GOAWAY, RST_STREAM, PUSH_PROMISE, and related frames.
 * <p>
 * A single request or response usually appears at the encoder input as an ordered object flow:
 * <pre>
 *   [HttpRequest/HttpResponse] -> [HttpHeaders]* -> [LastHttpHeaders] -> [HttpContent]* -> [LastHttpContent]
 * </pre>
 * Start lines and header fields are rewritten into HTTP/2 header blocks, content objects are sliced
 * into DATA frames, and control events are converted into the corresponding control frames through
 * {@link #onEvent(ProtoContext, SoEvent)}.
 * <p>
 * Typical usage:
 * <pre>
 *   ctx.addLastEncoder("h2-object", new Http2ObjectEncoder(false));
 *   ctx.addLastEncoder("h2-frame", new Http2FrameEncoder());
 * </pre>
 * <p>
 * Pipeline view:
 * <pre>
 *   HttpObject + Http2 events
 *      -> Http2ObjectEncoder
 *      -> Http2Frame
 *      -> Http2FrameEncoder
 *      -> socket bytes
 * </pre>
 * <p>
 * This layer also handles connection preface and settings initiation, stream-ID allocation, HPACK
 * header-block encoding, DATA slicing, half-close tracking, and mapping protocol errors to control
 * frames.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-03-25
 */
class Http2ObjectEncoder implements ProtoHandler<HttpObject, Http2Frame> {
    private static final Logger        logger                 = Logger.getLogger(Http2ObjectEncoder.class);
    private static final int           DEFAULT_MAX_FRAME_SIZE = 16384;
    private final        boolean       serverMode;
    private final        Http2Settings localSettings;

    public Http2ObjectEncoder(boolean serverMode) {
        this(serverMode, Http2Settings.defaultLocalSettings(serverMode));
    }

    public Http2ObjectEncoder(boolean serverMode, Http2Settings localSettings) {
        this.serverMode = serverMode;
        this.localSettings = localSettings != null ? new Http2Settings(localSettings) : Http2Settings.defaultLocalSettings(serverMode);
        // HPACK limits and decoded table-size updates use a non-negative int.
        this.localSettings.headerTableSize(Math.min(this.localSettings.headerTableSize(), Integer.MAX_VALUE));
    }

    @Override
    public void onInit(String name, int poolSize, ProtoContext context) {
        if (context.rootContext(Http2ContextImpl.class) == null) {
            new Http2ContextImpl(this.serverMode, this.localSettings).attach(context);
        }
        Http2EncoderContent state = context.rootContext(Http2EncoderContent.class);
        if (state == null) {
            state = new Http2EncoderContent(this.serverMode);
            Http2EncoderContent shared = context.rootContext(Http2EncoderContent.class, state);
            if (shared != null) {
                state = shared;
            }
        }

        if (context.context(Http2EncoderContent.class) == null) {
            context.context(Http2EncoderContent.class, state);
        }
    }

    @Override
    public void onActive(ProtoContext context) {
        Http2ContextImpl.require(context).activate(context);
    }

    @Override
    public boolean onEvent(ProtoContext context, SoEvent event) throws Throwable {
        Http2TlsSupport tls = context.rootContext(Http2TlsSupport.class);
        if (tls != null && tls.isRejected()) {
            return true;
        }
        try {
            Object eventData = event.getData();
            if (eventData != null && eventData.getClass() == SoCloseEvent.class) {
                Http2DecoderContent connection = context.context(Http2DecoderContent.class);
                Http2EncoderContent state = context.context(Http2EncoderContent.class);
                if (state.isPrefaceSent() && !connection.hasSentGoaway() && !connection.controlOverflow()) {
                    this.sendGoaway(context, new Http2GoawayEvent(0, connection.lastEmittedStreamId(), Http2ErrorCode.NO_ERROR, null));
                }
                return true;
            }
            if (eventData instanceof Http2PingEvent) {
                this.sendPing(context, (Http2PingEvent) eventData);
                return false;
            }

            if (eventData instanceof Http2GoawayEvent) {
                this.sendGoaway(context, (Http2GoawayEvent) eventData);
                return false;
            }

            if (eventData instanceof Http2ResetEvent) {
                this.sendResetStream(context, (Http2ResetEvent) eventData);
                return false;
            }

            if (eventData instanceof Http2PriorityEvent) {
                this.sendPriority(context, (Http2PriorityEvent) eventData);
                return false;
            }

            if (eventData instanceof Http2PushPromiseEvent) {
                this.sendPushPromise(context, (Http2PushPromiseEvent) eventData);
                return false;
            }

            return true;
        } catch (HttpProtocolStreamException | HttpProtocolConnectionException e) {
            this.handleProtocolError(context, e);
            return false;
        }
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Http2Frame> dst) throws Throwable {
        Http2EncoderContent state = context.context(Http2EncoderContent.class);
        if (state.isReleased()) {
            return ProtoStatus.Next;
        }
        Http2TlsSupport tls = context.rootContext(Http2TlsSupport.class);
        if (tls != null && tls.isRejected()) {
            state.release();
            src.skipMessage(src.queueSize());
            return ProtoStatus.Next;
        }
        Http2DecoderContent connection = context.context(Http2DecoderContent.class);
        if (!state.beginEncoding()) {
            return ProtoStatus.Next;
        }

        try {
            this.offerConnectionPrefaceIfNeeded(context, dst);
            connection.applyPendingEncoderSettings(state);
            if (state.hasPendingPreface() || !this.flushPendingControlFrames(context, dst)) {
                return ProtoStatus.Next;
            }

            if (state.isClosingAfterError()) {
                state.releaseStreams();
                src.skipMessage(src.queueSize());
                return ProtoStatus.Next;
            }

            // Maintain input and output progress while draining.
            do {
                this.admitMessages(state, connection, context, src);
                Iterator<Http2OutboundStream> iterator = state.drainStreams();
                while (!state.isClosingAfterError() && iterator.hasNext()) {
                    Http2OutboundStream stream = iterator.next();
                    // Connection and stream must still accept output.
                    while (!state.isClosingAfterError() && !stream.canceled &&
                            // Input and downstream capacity must both be available.
                            stream.input.hasMore() && dst.hasSlot()) {
                        boolean complete;
                        try {
                            complete = this.encodeHttpObject(state, stream, context, stream.input.peekMessage(), dst);
                        } catch (HttpProtocolStreamException e) {
                            stream.release();
                            this.handleStreamError(context, e);
                            if (state.isReleased()) {
                                return ProtoStatus.Next;
                            }

                            break;
                        } catch (RuntimeException | Error e) {
                            stream.release();
                            throw e;
                        }
                        // A synchronous END_STREAM callback may close and release the stream map.
                        if (state.isReleased()) {
                            return ProtoStatus.Next;
                        }
                        if (!complete) {
                            break;
                        }

                        stream.completeMessage();
                        if (state.isReleased()) {
                            return ProtoStatus.Next;
                        }
                    }
                    if (stream.canceled || (!stream.input.hasMore() && !stream.stream.canSendData() && !stream.trailersSent)) {
                        stream.input.discard();
                        stream.stream.outbound(null);
                        iterator.remove();
                        connection.retireCompletedStream(stream.stream);
                    }
                    if (state.hasOpenHeaderBlock() || !dst.hasSlot()) {
                        break;
                    }
                }
            } while (!state.isClosingAfterError() && src.hasMore() && dst.hasSlot() &&
                    // Finish any pending header block first.
                    !state.hasOpenHeaderBlock());
            this.flushPendingControlFrames(context, dst);
            return ProtoStatus.Next;
        } finally {
            state.finishEncoding();
        }
    }

    @Override
    public void onClose(ProtoContext context) {
        Http2EncoderContent state = context.context(Http2EncoderContent.class);
        if (state != null) {
            state.release();
        }
    }

    private void admitMessages(Http2EncoderContent state, Http2DecoderContent connection, ProtoContext context, ProtoRcvQueue<HttpObject> src) {
        while (src.hasMore()) {
            HttpObject message = src.peekMessage();
            if (message == null) {
                src.skipMessage(1);
                continue;
            }

            long streamId;
            if (message instanceof HttpResponse) {
                streamId = this.resolveResponseStreamId(state, context, message);
            } else if (message instanceof HttpRequest && message.streamId() <= 0) {
                if (connection.lastLocalOpenedStreamId() > 0) {
                    state.reserveStreamId(connection.lastLocalOpenedStreamId());
                }
                streamId = state.allocateNextStreamId();
            } else {
                streamId = this.resolveActiveStreamId(state, message);
            }
            message.streamId(streamId);
            if (message instanceof HttpRequest) {
                state.reserveStreamId(streamId);
            }
            Http2Stream stream = connection.getStream(streamId);
            if (stream == null) {
                boolean idle = connection.isIdleStream(streamId);
                if (idle && !this.serverMode) {
                    stream = connection.getOrCreateStream(streamId);
                } else {
                    // A rejected server message must not allocate a peer request or local push ID.
                    stream = new Http2Stream(streamId);
                    if (!idle) {
                        stream.state(Http2StreamState.CLOSED);
                    }
                }
            }
            Http2OutboundStream outbound = state.stream(stream, src);
            src.drainToQueue(outbound.queueKey, 1);
        }
    }

    @Override
    public ProtoStatus onError(ProtoContext context, Throwable e, ProtoExceptionHolder eh) {
        if (!(e instanceof HttpProtocolStreamException) && !(e instanceof HttpProtocolConnectionException)) {
            return ProtoStatus.Next;
        }

        if (this.handleProtocolError(context, (HttpProtocolException) e)) {
            eh.clear();
            return ProtoStatus.Next;
        }

        eh.clear();
        return ProtoStatus.Stop;
    }

    private boolean handleProtocolError(ProtoContext context, HttpProtocolException protocolError) {
        if (protocolError instanceof HttpProtocolStreamException && protocolError.getStreamId() > 0) {
            try {
                this.handleStreamError(context, protocolError);
                return true;
            } catch (HttpProtocolConnectionException overflow) {
                protocolError = overflow;
            }
        }

        this.handleConnectionError(context, protocolError);
        if (context.context(Http2DecoderContent.class).controlOverflow()) {
            context.getChannel().closeNow();
        } else {
            context.getChannel().close();
        }
        return false;
    }

    private void offerConnectionPrefaceIfNeeded(ProtoContext context, ProtoSndQueue<Http2Frame> dst) {
        Http2EncoderContent state = context.context(Http2EncoderContent.class);
        if (!state.isPrefaceSent()) {
            state.markPrefaceSent();
            if (this.serverMode) {
                state.queuePreface(serverSettingsFrame(this.localSettings));
            } else {
                state.queuePreface(Http2ConnectionPreface.newClientFrame());
                state.queuePreface(settingsFrame(false, toSettingsMap(this.localSettings)));
            }

            int initialConnectionCredit = this.localSettings.connectionWindowSize() - 65535;
            if (initialConnectionCredit > 0) {
                state.queuePreface(buildWindowUpdateFrame(0, initialConnectionCredit));
            }
        }
        while (dst.hasSlot() && state.hasPendingPreface()) {
            Http2Frame frame = state.pollPrefaceFrame();
            if (frame.type() == Http2FrameType.SETTINGS) {
                context.context(Http2DecoderContent.class).markLocalSettingsSent((int) this.localSettings.headerTableSize());
                if (this.serverMode && this.queueInadequateSecurityGoaway(context, state)) {
                    // The TLS profile is prohibited: refuse the connection after the handshake (RFC 9113, 9.2.3).
                    dst.offerMessage(frame);
                    while (dst.hasSlot() && state.hasPendingPreface()) {
                        dst.offerMessage(state.pollPrefaceFrame());
                    }
                    context.getChannel().close();
                    return;
                }
            } else if (frame.type() == Http2FrameType.WINDOW_UPDATE) {
                context.context(Http2DecoderContent.class).receiveWindowUpdateSent(0, this.localSettings.connectionWindowSize() - 65535);
            }
            dst.offerMessage(frame);
        }
    }

    /**
     * RFC 9113 Section 9.2.3: a TLS 1.2 connection negotiated on a prohibited cipher is refused
     * with GOAWAY(INADEQUATE_SECURITY) once the HTTP/2 connection is up and GOAWAY can be sent.
     */
    private boolean queueInadequateSecurityGoaway(ProtoContext context, Http2EncoderContent state) {
        SslContext ssl = context.context(SslContext.class);
        if (!(ssl instanceof SslContextBasic) || !ssl.isReady()) {
            return false;
        }
        String cipher = Http2TlsSupport.prohibitedCipher(ssl);
        if (cipher == null) {
            return false;
        }
        String reason = "HTTP/2 default TLS profile cannot use " + cipher;
        state.queuePreface(goawayFrame(Integer.MAX_VALUE, Http2ErrorCode.INADEQUATE_SECURITY, reason.getBytes(StandardCharsets.US_ASCII), this.resolvePeerMaxFrameSize(context)));
        return true;
    }

    private boolean flushPendingControlFrames(ProtoContext context, ProtoSndQueue<Http2Frame> dst) {
        Http2EncoderContent state = context.context(Http2EncoderContent.class);
        if (state.hasPendingPreface() || !this.flushHeaderBlock(state, context, dst)) {
            return false;
        }

        Http2DecoderContent decoder = context.context(Http2DecoderContent.class);
        while (!state.isReleased() && dst.hasSlot()) {
            Http2Frame frame = this.nextControlFrame(decoder);
            if (frame != null) {
                dst.offerMessage(frame);
                continue;
            }

            Object control = state.pollControl(decoder);
            if (control == null) {
                return true;
            }

            if (control instanceof Http2Frame controlFrame) {
                // A SETTINGS reduction can arrive while GOAWAY is waiting for a send slot.
                int peerLimit = decoder.remoteMaxFrameSize();
                if (controlFrame.type() == Http2FrameType.GOAWAY && controlFrame.payloadLength() > peerLimit) {
                    controlFrame = new Http2Frame(controlFrame.type(), controlFrame.flags(), controlFrame.streamId(), controlFrame.payload(), controlFrame.payloadOffset(), peerLimit);
                }
                if (controlFrame.type() == Http2FrameType.RST_STREAM) {
                    decoder.recordSentReset(controlFrame.streamId());
                }
                dst.offerMessage(controlFrame);
            } else if (control instanceof Http2EncoderContent.PendingRequestRejection rejection) {
                this.writeRequestRejection(context, dst, state, decoder, rejection.streamId());
            } else {
                Http2EncoderContent.PendingPush push = (Http2EncoderContent.PendingPush) control;
                try {
                    Http2Stream promised = decoder.getStream(push.promisedStreamId);
                    if (promised == null || promised.state() != Http2StreamState.IDLE) {
                        continue;
                    }
                    if (state.isClosingAfterError()) {
                        decoder.closeStream(push.promisedStreamId);
                        continue;
                    }
                    if (!decoder.canSendPushPromise(push.streamId)) {
                        decoder.closeStream(push.promisedStreamId);
                        this.fireEventRcv(context, Http2ResetEvent.class, new Http2ResetEvent(push.promisedStreamId, Http2ErrorCode.CANCEL).remote(false));
                        continue;
                    }

                    promised.state(Http2StreamState.RESERVED_LOCAL);
                    decoder.recordLocalStreamOpened(push.promisedStreamId);
                    state.stageHeaderBlock(push.streamId, push.promisedStreamId, state.encodeHeaders(push.headers), false);
                } finally {
                    push.headers.release();
                }
                if (!this.flushHeaderBlock(state, context, dst)) {
                    return false;
                }
            }
        }

        return false;
    }

    private void writeRequestRejection(ProtoContext context, ProtoSndQueue<Http2Frame> dst, Http2EncoderContent encoder, Http2DecoderContent connection, long streamId) {
        Http2Stream stream = connection.getStream(streamId);
        if (stream == null || !stream.isRejectingInitialFields()) {
            return;
        }
        if (encoder.isClosingAfterError() || connection.discardAfterSentGoaway(streamId)) {
            connection.closeStream(streamId);
            return;
        }

        // Encode on demand so the rejection observes every pending HPACK table size update.
        encoder.beginHeaderEncode();
        encoder.encodeHeader(HttpHeaderNames.PSEUDO_STATUS, "400", false);
        byte[] block = encoder.finishHeaderEncode();
        int flags = Http2Flags.END_HEADERS;
        if (stream.state() == Http2StreamState.OPEN) {
            flags |= Http2Flags.END_STREAM;
        }
        dst.offerMessage(Http2Frame.headers(streamId, flags, block));

        // If the peer already ended its side, RST_STREAM closes the stream after the status.
        connection.closeStream(streamId);
        encoder.offerControl(connection, resetStreamFrame(streamId, Http2ErrorCode.PROTOCOL_ERROR));
        this.fireEventRcv(context, Http2ResetEvent.class, new Http2ResetEvent(streamId, Http2ErrorCode.PROTOCOL_ERROR).remote(false));
    }

    private Http2Frame nextControlFrame(Http2DecoderContent state) {
        if (state.consumeSettingsAck()) {
            return Http2Frame.settingsAck();
        }

        byte[] ping = state.pollPendingPingAck();
        if (ping != null) {
            return pingFrame(true, ping);
        }

        Http2DecoderContent.PendingWindowUpdate update = state.pollPendingWindowUpdate();
        return update != null ? buildWindowUpdateFrame(update.streamId(), update.increment()) : null;
    }

    private boolean encodeHttpObject(Http2EncoderContent state, Http2OutboundStream stream, ProtoContext context, HttpObject message, ProtoSndQueue<Http2Frame> dst) {
        if (message.isBad()) {
            throw stream.error("cannot send a malformed message");
        }
        if (!this.serverMode && (stream.stream.streamId() & 1) == 0) {
            throw stream.error("client messages require a client-initiated stream");
        }

        if (this.serverMode) {
            if (stream.stream.state() == Http2StreamState.IDLE) {
                throw stream.error("response requires a received request or a sent PUSH_PROMISE");
            }
            if (stream.stream.state() == Http2StreamState.RESERVED_LOCAL && !context.context(Http2DecoderContent.class).hasLocalStreamCapacity()) {
                return false;
            }
        }
        if (!this.serverMode && stream.stream.state() == Http2StreamState.IDLE && !context.context(Http2DecoderContent.class).canStartRequest(stream.stream)) {
            return false;
        }
        if (message instanceof FullHttpResponse || message instanceof FullHttpRequest) {
            return this.encodeFullMessage(state, stream, context, message, dst);
        }
        if (message instanceof HttpResponse response) {
            this.requireStart(stream, false);
            stream.stageResponse(response);
            return true;
        }
        if (message instanceof HttpRequest request) {
            this.requireStart(stream, true);
            stream.stageRequest(request);
            return true;
        }
        if (message instanceof HttpHeaders) {
            if (stream.phase != 0) {
                return true;
            }

            stream.phase = 1;
            if (message instanceof TrailerHttpHeaders) {
                stream.requireTrailers(0);
                HttpHeaders headers = this.buildTrailerHeaders((HttpHeaders) message, stream);
                stream.trailersSent = true;
                return this.encodeHeaders(state, context, headers, stream.stream.streamId(), true, dst);
            }
            stream.appendInitialHeaders((HttpHeaders) message);
            return !(message instanceof LastHttpHeaders) || this.encodeStartLine(state, stream, context, dst);
        }

        if (!(message instanceof HttpContent) && !(message instanceof HttpByteBuf)) {
            throw stream.error("unsupported outgoing object");
        }

        ByteBuf body = message instanceof HttpContent ? ((HttpContent) message).content() : message instanceof HttpByteBuf ? ((HttpByteBuf) message).content() : null;
        boolean endStream = message instanceof LastHttpContent;
        if (stream.hasStartLine() && !this.encodeStartLine(state, stream, context, dst)) {
            return false;
        }
        if (endStream && stream.trailersSent) {
            if (body != null && body.readableBytes() > 0) {
                throw new HttpProtocolStreamException(stream.stream.streamId(), Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: nonempty content after trailers");
            }

            stream.trailersSent = false;
            return true;
        }
        boolean completesConnectResponse = !stream.informational && endStream && stream.handshakePending && (body == null || body.readableBytes() == 0);
        if (stream.informational || completesConnectResponse) {
            stream.checkContent(body != null ? body.readableBytes() : 0, false);
            stream.handshakePending = false;
            if (endStream) {
                stream.informational = false;
            }
            return true;
        }

        stream.handshakePending = false;
        return this.encodeData(context, stream, body, endStream, dst);
    }

    private boolean encodeFullMessage(Http2EncoderContent state, Http2OutboundStream stream, ProtoContext context, HttpObject message, ProtoSndQueue<Http2Frame> dst) {
        FullHttpRequest request = message instanceof FullHttpRequest ? (FullHttpRequest) message : null;
        FullHttpResponse response = message instanceof FullHttpResponse ? (FullHttpResponse) message : null;
        ByteBuf body = request != null ? request.content() : response.content();
        boolean hasBody = body != null && body.readableBytes() > 0;
        boolean hasTrailers = request != null ? request.hasTrailingHeaders() : response.hasTrailingHeaders();
        if (stream.phase == 0) {
            this.requireStart(stream, request != null);
            HttpVersion sourceVersion = request != null ? request.protocolVersion() : response.protocolVersion();
            stream.http1Message = sourceVersion.majorVersion() == 1;
            HttpHeaders headers = request != null ? this.buildRequestHeaders(request.method().name(), request.uri(), request.isMethodSensitive(), request.isUriSensitive(), request.scheme(), request.isSchemeSensitive(), request, stream) : this.buildResponseHeaders(response.status().codeAsString(), response.isStatusSensitive(), response, stream);
            try {
                stream.beginFields(this.validateHeaders(context, headers, stream.stream.streamId(), request != null, false), headers);
                stream.checkContent(body != null ? body.readableBytes() : 0, true);
                if (hasTrailers) {
                    stream.requireTrailers(body != null ? body.readableBytes() : 0);
                    HttpHeaders trailers = this.buildTrailerHeaders(request != null ? request.trailingHeaders() : response.trailingHeaders(), stream);
                    trailers.release();
                }
            } catch (RuntimeException | Error e) {
                headers.release();
                throw e;
            }
            stream.recordValidatedContent(body != null ? body.readableBytes() : 0);
            stream.phase = 1;
            if (!this.encodeHeaders(state, context, headers, stream.stream.streamId(), !hasBody && !hasTrailers && !stream.informational && !stream.tunnel, dst)) {
                return false;
            }
        }
        if (stream.phase == 1) {
            if (hasBody && !this.encodeData(context, stream, body, !hasTrailers && !stream.tunnel, dst)) {
                return false;
            }
            stream.phase = 2;
        }
        if (stream.phase == 2) {
            stream.phase = 3;
            if (hasTrailers && !this.encodeHeaders(state, context, this.buildTrailerHeaders(request != null ? request.trailingHeaders() : response.trailingHeaders(), stream), stream.stream.streamId(), true, dst)) {
                return false;
            }
        }
        stream.clearStartLine();
        stream.trailersSent = false;
        stream.informational = false;
        return true;
    }

    private void requireStart(Http2OutboundStream stream, boolean request) {
        if (request == this.serverMode) {
            throw stream.error("wrong outgoing message role");
        }
        stream.requireStart();
    }

    private boolean encodeStartLine(Http2EncoderContent state, Http2OutboundStream stream, ProtoContext context, ProtoSndQueue<Http2Frame> dst) {
        HttpHeaders headers = stream.requestPending ? this.buildRequestHeaders(stream.method, stream.path, stream.methodSensitive, stream.pathSensitive, stream.scheme, stream.schemeSensitive, stream.pendingHeaders, stream) : this.buildResponseHeaders(stream.statusCode, stream.statusSensitive, stream.pendingHeaders, stream);
        try {
            stream.beginFields(this.validateHeaders(context, headers, stream.stream.streamId(), stream.requestPending, false), headers);
            stream.handshakePending = stream.tunnel;
        } catch (RuntimeException | Error e) {
            headers.release();
            throw e;
        }
        stream.clearStartLine();
        return this.encodeHeaders(state, context, headers, stream.stream.streamId(), false, dst);
    }

    private void recordOutboundHalfClosed(ProtoContext context, long streamId) {
        Http2Stream stream = context.context(Http2DecoderContent.class).getStream(streamId);
        if (stream != null && !stream.markLocalHalfClosed()) {
            return;
        }

        this.fireEventRcv(context, Http2StreamCloseEvent.class, new Http2StreamCloseEvent(streamId, false).remote(false));
    }

    private long resolveResponseStreamId(Http2EncoderContent state, ProtoContext context, HttpObject responseObject) {
        long streamId = responseObject.streamId();
        Http2DecoderContent decoderState = context.context(Http2DecoderContent.class);
        if (streamId > 0) {
            state.setCurrentStreamId(streamId);
            if (decoderState != null && !Http2MessageFields.informational(responseObject)) {
                decoderState.removeFromResponseQueue(streamId);
            }
            return streamId;
        }

        if (decoderState != null) {
            long queuedStreamId = Http2MessageFields.informational(responseObject) ? decoderState.peekResponseStreamId() : decoderState.pollResponseStreamId();
            streamId = queuedStreamId;
            if (streamId > 0) {
                state.setCurrentStreamId(queuedStreamId);
                responseObject.streamId(queuedStreamId);
                return queuedStreamId;
            }
        }

        long currentStreamId = state.currentStreamId();
        streamId = currentStreamId;
        if (streamId > 0) {
            responseObject.streamId(currentStreamId);
            return currentStreamId;
        }

        String msg = "HTTP/2: missing response streamId";
        throw new HttpProtocolConnectionException(Http2ErrorCode.PROTOCOL_ERROR, msg);
    }

    private long resolveActiveStreamId(Http2EncoderContent state, HttpObject httpObject) {
        long streamId = httpObject.streamId();
        if (streamId > 0) {
            state.setCurrentStreamId(streamId);
            return streamId;
        }

        long currentStreamId = state.currentStreamId();
        streamId = currentStreamId;
        if (streamId > 0) {
            httpObject.streamId(currentStreamId);
            return currentStreamId;
        }

        String msg = "HTTP/2: missing active streamId";
        throw new HttpProtocolConnectionException(Http2ErrorCode.PROTOCOL_ERROR, msg);
    }

    private HttpHeaders buildResponseHeaders(String statusCode, boolean sensitive, HttpHeaders regularHeaders, Http2OutboundStream stream) {
        // A native 426 requires Upgrade. HTTP/2 prohibits that field and cannot switch protocols.
        if (!stream.http1Message && StringUtils.equals(HttpStatus.UPGRADE_REQUIRED.codeAsString(), statusCode)) {
            throw new HttpProtocolStreamException(stream.stream.streamId(), Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2 cannot originate a 426 Upgrade Required response");
        }

        HttpHeaders target = HttpObjectUtils.newHeaders();
        try {
            target.addHeader(HttpHeaderNames.PSEUDO_STATUS, statusCode, sensitive);
            this.copyRegularHeaders(regularHeaders, target, stream, false, false);
            if (StringUtils.equals(HttpStatus.METHOD_NOT_ALLOWED.codeAsString(), statusCode) && !target.containsHeader(HttpHeaderNames.ALLOW)) {
                throw new HttpProtocolStreamException(stream.stream.streamId(), Http2ErrorCode.PROTOCOL_ERROR, "405 requires an Allow field");
            }
            if (!StringUtils.equals(HttpStatus.NOT_MODIFIED.codeAsString(), statusCode) && !stream.stream.isRequestMethod(HttpMethod.HEAD)) {
                this.requireDecodedTransferContent(regularHeaders, stream);
            }
            String challengeField = HttpHeaderUtils.requiredAuthenticationChallenge(statusCode);
            if (challengeField != null) {
                List<String> challenges = target.getValues(challengeField);
                if (challenges.isEmpty() || !challenges.stream().allMatch(HttpHeaderUtils::hasValidAuthenticationChallenges)) {
                    throw new HttpProtocolStreamException(stream.stream.streamId(), Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2 response requires valid " + challengeField + " challenges");
                }
            }
            return target;
        } catch (RuntimeException | Error e) {
            target.release();
            throw e;
        }
    }

    private HttpHeaders buildRequestHeaders(String method, String uri, boolean methodSensitive, boolean uriSensitive, String requestScheme, boolean schemeSensitive, HttpHeaders regularHeaders, Http2OutboundStream stream) {
        this.requireDecodedTransferContent(regularHeaders, stream);
        long streamId = stream.stream.streamId();
        HttpHeaders target = HttpObjectUtils.newHeaders();

        try {
            if (stream.http1Message) {
                try {
                    HttpUriUtils.validateHttp1RequestTarget(uri, HttpMethod.valueOf(method));
                } catch (HttpProtocolException | IllegalArgumentException e) {
                    throw new HttpProtocolStreamException(streamId, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: invalid HTTP/1 request target: " + e.getMessage());
                }
            }
            target.addHeader(HttpHeaderNames.PSEUDO_METHOD, method, methodSensitive);
            String protocol = regularHeaders != null ? regularHeaders.getString(HttpHeaderNames.PSEUDO_PROTOCOL) : null;
            boolean classicConnect = StringUtils.equals("CONNECT", method) && protocol == null;
            String authority = regularHeaders != null ? regularHeaders.getString(HttpHeaderNames.PSEUDO_AUTHORITY) : null;
            if (classicConnect) {
                if (uriSensitive) {
                    target.addHeader(HttpHeaderNames.PSEUDO_AUTHORITY, uri, true);
                }
                this.addMappedHeader(target, HttpHeaderNames.PSEUDO_AUTHORITY, uri, regularHeaders, authority != null ? HttpHeaderNames.PSEUDO_AUTHORITY : HttpHeaderNames.HOST);
            } else {
                if (protocol != null) {
                    this.addMappedHeader(target, HttpHeaderNames.PSEUDO_PROTOCOL, protocol, regularHeaders, HttpHeaderNames.PSEUDO_PROTOCOL);
                }
                String host = authority != null ? authority : regularHeaders != null ? regularHeaders.getString(HttpHeaderNames.HOST) : null;
                String schemeName = regularHeaders != null ? regularHeaders.getString(HttpHeaderNames.PSEUDO_SCHEME) : null;
                boolean invalidExplicitScheme = schemeName != null && !HttpUriUtils.isUriScheme(schemeName);
                boolean invalidRequestScheme = requestScheme != null && !HttpUriUtils.isUriScheme(requestScheme);
                if (invalidExplicitScheme || invalidRequestScheme) {
                    throw new HttpProtocolStreamException(streamId, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: invalid request scheme");
                }

                if (requestScheme != null) {
                    if (schemeName != null && !StringUtils.equalsIgnoreCase(requestScheme, schemeName)) {
                        throw new HttpProtocolStreamException(streamId, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: conflicting request scheme");
                    }
                    schemeName = requestScheme;
                }
                boolean absolute = stream.http1Message && !uri.startsWith("/") && !StringUtils.equals(uri, "*");
                String path = uri;
                if (absolute) {
                    Http2RequestTarget absoluteTarget = new Http2RequestTarget(uri, method);
                    if (schemeName != null && !StringUtils.equalsIgnoreCase(absoluteTarget.scheme(), schemeName)) {
                        throw new HttpProtocolStreamException(streamId, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: conflicting absolute-target scheme");
                    }

                    schemeName = absoluteTarget.scheme();
                    schemeSensitive |= uriSensitive;
                    host = absoluteTarget.authority();
                    if (authority != null && !StringUtils.equals(authority, host)) {
                        if (host == null || !(StringUtils.equalsIgnoreCase("http", schemeName) || StringUtils.equalsIgnoreCase("https", schemeName))) {
                            throw new HttpProtocolStreamException(streamId, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: conflicting absolute-target authority");
                        }

                        try {
                            HttpUriUtils.validateAuthority(authority, true, false);
                        } catch (HttpProtocolException e) {
                            throw new HttpProtocolStreamException(streamId, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: invalid explicit authority: " + e.getMessage());
                        }
                        if (!Http2MessageFields.sameAuthority(host, authority, schemeName)) {
                            throw new HttpProtocolStreamException(streamId, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: conflicting absolute-target authority");
                        }
                    }
                    path = absoluteTarget.path();
                }
                if (schemeName == null) {
                    throw new HttpProtocolStreamException(streamId, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: request target scheme is required");
                }

                target.addHeader(HttpHeaderNames.PSEUDO_PATH, path, uriSensitive);
                if (host != null) {
                    if (absolute) {
                        if (uriSensitive) {
                            target.addHeader(HttpHeaderNames.PSEUDO_AUTHORITY, host, true);
                        }
                        this.addMappedHeader(target, HttpHeaderNames.PSEUDO_AUTHORITY, host, regularHeaders, HttpHeaderNames.PSEUDO_AUTHORITY);
                    } else {
                        this.addMappedHeader(target, HttpHeaderNames.PSEUDO_AUTHORITY, host, regularHeaders, authority != null ? HttpHeaderNames.PSEUDO_AUTHORITY : HttpHeaderNames.HOST);
                    }
                }
                schemeName = StringUtils.lowerCase(schemeName, Locale.ROOT);
                if (schemeSensitive) {
                    target.addHeader(HttpHeaderNames.PSEUDO_SCHEME, schemeName, true);
                }
                this.addMappedHeader(target, HttpHeaderNames.PSEUDO_SCHEME, schemeName, regularHeaders, HttpHeaderNames.PSEUDO_SCHEME);
            }
            this.copyRegularHeaders(regularHeaders, target, stream, true, false);
            return target;
        } catch (RuntimeException | Error e) {
            target.release();
            throw e;
        }
    }

    private void addMappedHeader(HttpHeaders target, String name, String value, HttpHeaders source, String sourceName) {
        if (source != null) {
            source.forEachHeader((field, ignored, sensitive) -> {
                if (sensitive && StringUtils.equalsIgnoreCase(field, sourceName) && !target.containsHeader(name)) {
                    target.addHeader(name, value, true);
                }
            });
        }
        if (!target.containsHeader(name)) {
            target.addHeader(name, value);
        }
    }

    private HttpHeaders buildTrailerHeaders(HttpHeaders regularHeaders, Http2OutboundStream stream) {
        long streamId = stream.stream.streamId();
        HttpHeaders target = HttpObjectUtils.newHeaders();

        try {
            this.copyRegularHeaders(regularHeaders, target, stream, !this.serverMode, true);
            this.validateHeaders(null, target, streamId, !this.serverMode, true);
            stream.checkTrailers(target);
            return target;
        } catch (RuntimeException | Error e) {
            target.release();
            throw e;
        }
    }

    private void requireDecodedTransferContent(HttpHeaders headers, Http2OutboundStream stream) {
        // HTTP objects contain dechunked bytes. Any other transfer coding still applies to their content.
        if (HttpHeaderUtils.hasAppliedTransferCoding(headers)) {
            throw stream.error("decode the transfer coding before encoding the content in HTTP/2");
        }
    }

    private void copyRegularHeaders(HttpHeaders source, HttpHeaders target, Http2OutboundStream stream, boolean request, boolean trailers) {
        long streamId = stream.stream.streamId();
        if (!trailers) {
            stream.connectionFields = Set.of();
        }
        if (source == null || source.headerSize() == 0) {
            return;
        }

        if (!trailers && source.containsHeader(HttpHeaderNames.CONNECTION)) {
            // Connection options apply to both field sections, including staged trailers.
            try {
                stream.connectionFields = HttpHeaderUtils.connectionOptions(source);
            } catch (HttpBadRequestException failure) {
                throw new HttpProtocolStreamException(streamId, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: " + failure.getMessage());
            }
        }
        source.forEachHeader((headerName, value, sensitive) -> {
            for (int i = 0; i < headerName.length(); i++) {
                if (headerName.charAt(i) > 127) {
                    throw new HttpProtocolStreamException(streamId, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: non-ASCII field name");
                }
            }
            String name = StringUtils.lowerCase(headerName, Locale.ROOT);
            if (trailers && HttpHeaderUtils.isHeaderOnlyField(name)) {
                throw new HttpProtocolStreamException(streamId, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: header-only field in trailers: " + name);
            }
            if (name.startsWith(":")) {
                boolean notRequestHeaders = trailers || !request;
                boolean supportedPseudoHeader = !notRequestHeaders && (StringUtils.equals(name, ":protocol") || StringUtils.equals(name, ":authority") || StringUtils.equals(name, ":scheme"));
                if (!supportedPseudoHeader || source.getValues(headerName).size() != 1) {
                    throw new HttpProtocolStreamException(streamId, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: unexpected outgoing pseudo-header");
                }
                return;
            }
            if (StringUtils.equals(name, HttpHeaderNames.UPGRADE)) {
                // HTTP/1.x translation removes the previous hop's upgrade negotiation.
                if (stream.http1Message && !trailers) {
                    return;
                }
                throw new HttpProtocolStreamException(streamId, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: Upgrade is not supported; use extended CONNECT");
            }
            if (StringUtils.equals(name, HttpHeaderNames.CONNECTION) || StringUtils.equals(name, HttpHeaderNames.TRANSFER_ENCODING) || StringUtils.equals(name, HttpHeaderNames.KEEP_ALIVE) || StringUtils.equals(name, HttpHeaderNames.PROXY_CONNECTION) || StringUtils.equals(name, HttpHeaderNames.HOST)) {
                if (trailers) {
                    throw new HttpProtocolStreamException(streamId, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: connection or routing field in trailers");
                }
                return;
            }
            if (stream.connectionFields.contains(name)) {
                return;
            }

            target.addHeader(name, value, sensitive);
        });
    }

    private Http2MessageFields validateHeaders(ProtoContext context, HttpHeaders headers, long streamId, boolean request, boolean trailers) {
        boolean connect = context != null && context.context(Http2DecoderContent.class).remoteConnectEnabled();
        Http2MessageFields fields = new Http2MessageFields(streamId, request, trailers, connect);

        headers.forEachHeader((name, value, sensitive) -> {
            fields.field(name, value, sensitive);
            if (HttpHeaderUtils.usesNegotiationWeights(name) && !HttpHeaderUtils.hasValidNegotiationWeights(value)) {
                throw new HttpProtocolStreamException(streamId, Http2ErrorCode.PROTOCOL_ERROR, "invalid quality value in " + name);
            }
            if (request && StringUtils.equals(HttpHeaderNames.MAX_FORWARDS, name) && HttpHeaderUtils.normalizeMaxForwards(value) == null) {
                throw new HttpProtocolStreamException(streamId, Http2ErrorCode.PROTOCOL_ERROR, "Max-Forwards requires one decimal value");
            }
        });
        fields.finish();
        if (fields.contentLength >= 0) {
            headers.setHeader(HttpHeaderNames.CONTENT_LENGTH, Long.toString(fields.contentLength));
        }
        return fields;
    }

    private boolean encodeHeaders(Http2EncoderContent state, ProtoContext context, HttpHeaders headers, long streamId, boolean endStream, ProtoSndQueue<Http2Frame> dst) {
        try {
            state.stageHeaderBlock(streamId, 0, state.encodeHeaders(headers), endStream);
        } finally {
            headers.release();
        }
        Http2DecoderContent connection = context.context(Http2DecoderContent.class);
        Http2Stream stream = connection.getOrCreateStream(streamId);
        if (stream.state() == Http2StreamState.IDLE) {
            stream.state(Http2StreamState.OPEN);
            connection.recordLocalStreamOpened(streamId);
        } else if (stream.state() == Http2StreamState.RESERVED_LOCAL) {
            stream.state(Http2StreamState.HALF_CLOSED_REMOTE);
        }
        return this.flushHeaderBlock(state, context, dst);
    }

    private boolean flushHeaderBlock(Http2EncoderContent state, ProtoContext context, ProtoSndQueue<Http2Frame> dst) {
        if (!state.hasOpenHeaderBlock()) {
            return true;
        }

        while (dst.hasSlot()) {
            Http2Frame frame = state.nextHeaderFrame(this.resolvePeerMaxFrameSize(context));
            boolean last = Http2Flags.endHeaders(frame.flags());
            boolean endStream = last && state.headerBlockEndsStream();
            dst.offerMessage(frame);
            if (last) {
                state.finishHeaderBlock();
                if (endStream) {
                    this.recordOutboundHalfClosed(context, frame.streamId());
                }
                return true;
            }
            if (state.isReleased()) {
                return false;
            }
        }

        return false;
    }

    private boolean encodeData(ProtoContext context, Http2OutboundStream stream, ByteBuf body, boolean endStream, ProtoSndQueue<Http2Frame> dst) {
        int length = body != null ? body.readableBytes() : 0;
        long streamId = stream.stream.streamId();
        if (!stream.stream.canSendData()) {
            throw stream.error("content after END_STREAM");
        }

        stream.validateNextContent(length, endStream);
        if (length == 0) {
            if (!dst.hasSlot()) {
                return false;
            }

            if (endStream) {
                dst.offerMessage(Http2Frame.data(streamId, Http2Flags.END_STREAM, new byte[0]));
                this.recordOutboundHalfClosed(context, streamId);
            }
            return true;
        }

        Http2DecoderContent connection = context.context(Http2DecoderContent.class);
        while (stream.remainingBody(length) > 0 && dst.hasSlot()) {
            int requested = Math.min(stream.remainingBody(length), this.resolvePeerMaxFrameSize(context));
            int chunk = connection.reserveSendBytes(stream.stream, requested);
            if (chunk == 0) {
                // Transport EOF rules out any later WINDOW_UPDATE; do not stall graceful close.
                if (connection.inputEnded()) {
                    throw new HttpProtocolStreamException(streamId, Http2ErrorCode.CANCEL, "HTTP/2: input ended before send credit was available");
                }
                return false;
            }

            Http2Frame frame = stream.nextDataFrame(body, length, chunk, endStream);
            dst.offerMessage(frame);
            if (Http2Flags.endStream(frame.flags())) {
                this.recordOutboundHalfClosed(context, streamId);
            }
        }

        return stream.remainingBody(length) == 0;
    }

    private void sendPing(ProtoContext context, Http2PingEvent event) throws Throwable {
        try {
            byte[] opaqueData = new byte[8];
            event.getData().getBytes(0, opaqueData, 0, opaqueData.length);
            Http2Frame frame = pingFrame(false, opaqueData);
            this.sendEncodedFrame(context, frame);
        } finally {
            event.release();
        }
    }

    private void sendGoaway(ProtoContext context, Http2GoawayEvent event) {
        Http2DecoderContent connection = context.context(Http2DecoderContent.class);
        Http2Frame frame = goawayFrame(event.lastAcceptedId(), event.errorCode(), event.debugData(), connection.remoteMaxFrameSize());
        connection.recordSentGoaway(event.lastAcceptedId());

        boolean closing = event.errorCode() != Http2ErrorCode.NO_ERROR;
        if (closing) {
            Http2EncoderContent encoder = context.context(Http2EncoderContent.class);
            encoder.closeAfterErrorGoaway();
            connection.failReceiving();
        }

        this.sendEncodedFrame(context, frame);
        this.fireEventRcv(context, Http2GoawayEvent.class, event);
        if (closing) {
            context.getChannel().close();
        }
    }

    private void sendResetStream(ProtoContext context, Http2ResetEvent resetEvent) {
        long streamId = resetEvent.streamId();
        if (streamId <= 0) {
            return;
        }

        long code = normalizeResetErrorCode(resetEvent.errorCode());
        Http2DecoderContent connection = context.context(Http2DecoderContent.class);
        Http2Stream stream = connection.getStream(streamId);
        Http2ResetEvent outcome = resetEvent;
        if (this.serverMode && code == Http2ErrorCode.REFUSED_STREAM && stream != null && stream.isInitialObjectPublished()) {
            // The application could have acted on the request, so the peer must not be promised a safe retry.
            code = Http2ErrorCode.CANCEL;
            outcome = new Http2ResetEvent(streamId, code);
        }
        boolean cancelAtServer = resetEvent.errorCode() == Http2ResetEvent.CANCEL && this.serverMode;
        if (cancelAtServer && stream != null && stream.state() == Http2StreamState.HALF_CLOSED_LOCAL) {
            // A completed response survives cancellation of the remaining upload (RFC 9113, 8.1).
            code = Http2ErrorCode.NO_ERROR;
        }
        boolean sendReset = stream != null && stream.state() != Http2StreamState.IDLE && stream.state() != Http2StreamState.CLOSED;
        connection.closeStream(streamId);
        connection.removeFromResponseQueue(streamId);
        if (sendReset) {
            this.sendEncodedFrame(context, resetStreamFrame(streamId, code));
        }
        this.fireEventRcv(context, Http2ResetEvent.class, outcome);
    }

    private void sendPriority(ProtoContext context, Http2PriorityEvent event) {
        Http2Frame frame = priorityFrame(event.streamId(), event.streamDependency(), event.weight(), event.exclusive());
        this.sendEncodedFrame(context, frame);
    }

    private void sendPushPromise(ProtoContext context, Http2PushPromiseEvent event) {
        if (!this.serverMode) {
            String msg = "HTTP/2: client endpoint must not send PUSH_PROMISE frames";
            throw new HttpProtocolConnectionException(Math.toIntExact(event.streamId()), Http2ErrorCode.PROTOCOL_ERROR, msg);
        }

        Http2DecoderContent decoder = context.context(Http2DecoderContent.class);
        long promisedId = event.promisedStreamId();
        // The connection and parent stream must allow push.
        if (!decoder.canSendPushPromise(event.streamId()) ||
                // The promised stream must be a new server stream.
                promisedId <= 0 || promisedId > Integer.MAX_VALUE || (promisedId & 1) != 0 || !decoder.isIdleStream(promisedId) ||
                // The promise also needs a header block.
                event.headers() == null) {
            throw new HttpProtocolStateException("HTTP/2: PUSH_PROMISE requires an open client stream, a new even stream id, and an enabled peer");
        }
        if (!decoder.hasPushReservationCapacity()) {
            throw new HttpProtocolStreamException(promisedId, Http2ErrorCode.ENHANCE_YOUR_CALM, "HTTP/2: too many reserved push streams");
        }

        DefaultHttpHeaders headers = HttpObjectUtils.newHeaders();
        try {
            headers.appendHeaders(event.headers());
            HttpHeaderUtils.addSingletonFields(0, headers, true);
            Http2MessageFields fields = this.validateHeaders(context, headers, promisedId, true, false);
            fields.finishPushPromise();

            // An allocated promise stays wire-idle until the first PUSH_PROMISE is emitted.
            decoder.getOrCreateStream(promisedId).recordRequestMethod(fields.method);
            Http2EncoderContent state = context.context(Http2EncoderContent.class);
            state.reserveStreamId(promisedId);
            state.offerControl(decoder, new Http2EncoderContent.PendingPush(event.streamId(), promisedId, headers));
        } catch (HttpProtocolStreamException e) {
            headers.release();
            throw new HttpProtocolStateException(e.getMessage());
        } catch (RuntimeException | Error e) {
            headers.release();
            throw e;
        }
        context.flush();
    }

    private void sendEncodedFrame(ProtoContext context, Http2Frame frame) {
        if (frame != null) {
            context.context(Http2EncoderContent.class).offerControl(context.context(Http2DecoderContent.class), frame);
            context.flush();
        }
    }

    private int resolvePeerMaxFrameSize(ProtoContext context) {
        if (context != null) {
            Http2DecoderContent decoderState = context.context(Http2DecoderContent.class);
            if (decoderState != null) {
                return decoderState.remoteMaxFrameSize();
            }
        }

        return DEFAULT_MAX_FRAME_SIZE;
    }

    private void handleStreamError(ProtoContext context, HttpProtocolException protocolError) {
        long streamId = protocolError.getStreamId();
        Http2DecoderContent state = context.context(Http2DecoderContent.class);
        Http2Stream stream = state != null ? state.getStream(streamId) : null;
        boolean closed = stream != null && stream.state() == Http2StreamState.CLOSED;
        boolean opened = stream != null && !closed && stream.state() != Http2StreamState.IDLE;
        if (state != null && !closed) {
            state.closeStream(streamId);
            state.removeFromResponseQueue(streamId);
        }

        long errorCode = resolveErrorCode(protocolError.errorCode(), Http2ErrorCode.INTERNAL_ERROR);
        if (opened) {
            this.sendEncodedFrame(context, resetStreamFrame(streamId, errorCode));
        }

        Http2ResetEvent event = new Http2ResetEvent(streamId, errorCode).remote(false);
        this.fireEventRcv(context, Http2ResetEvent.class, event);
    }

    private void handleConnectionError(ProtoContext context, HttpProtocolException protocolError) {
        Http2DecoderContent state = context.context(Http2DecoderContent.class);
        long lastAcceptedStreamId = state != null ? Math.max(state.lastEmittedStreamId(), 0) : 0;
        byte[] debugData = buildDebugData(protocolError);
        long errorCode = resolveErrorCode(protocolError.errorCode(), Http2ErrorCode.INTERNAL_ERROR);
        if (state == null || !state.controlOverflow()) {
            try {
                if (state != null) {
                    state.recordSentGoaway(lastAcceptedStreamId);
                }
                this.sendEncodedFrame(context, goawayFrame(lastAcceptedStreamId, errorCode, debugData, this.resolvePeerMaxFrameSize(context)));
            } catch (HttpProtocolConnectionException overflow) {
                if (state == null || !state.controlOverflow()) {
                    throw overflow;
                }
            }
        }
        if (state != null && state.controlOverflow()) {
            state.failReceiving();
            errorCode = Http2ErrorCode.ENHANCE_YOUR_CALM;
        }

        Http2GoawayEvent event = new Http2GoawayEvent(0, lastAcceptedStreamId, errorCode, debugData).remote(false);
        this.fireEventRcv(context, Http2GoawayEvent.class, event);
    }

    private <T> void fireEventRcv(ProtoContext context, Class<T> eventType, T event) {
        try {
            context.context(Http2DecoderContent.class).publishEvent(context, eventType, event, true);
        } catch (Throwable e) {
            logger.error("Error occurred while publishing downstream HTTP/2 event: " + eventType.getSimpleName(), e);
        }
    }

    private static Http2Frame buildWindowUpdateFrame(long streamId, int increment) {
        byte[] payload = new byte[4];
        payload[0] = (byte) ((increment >> 24) & 0x7F);
        payload[1] = (byte) ((increment >> 16) & 0xFF);
        payload[2] = (byte) ((increment >> 8) & 0xFF);
        payload[3] = (byte) (increment & 0xFF);
        return Http2Frame.windowUpdate(streamId, payload);
    }

    private static Http2Frame settingsFrame(boolean ack, Map<Integer, Long> settings) {
        if (ack) {
            return Http2Frame.settingsAck();
        }

        int size = CollectionUtils.size(settings);
        byte[] payload = new byte[size * 6];
        int offset = 0;
        if (settings != null) {
            for (Map.Entry<Integer, Long> entry : settings.entrySet()) {
                int id = entry.getKey();
                long value = entry.getValue();
                payload[offset++] = (byte) ((id >> 8) & 0xFF);
                payload[offset++] = (byte) (id & 0xFF);
                write32Bits(payload, offset, value);
                offset += 4;
            }
        }
        return Http2Frame.settings(Http2Flags.NONE, payload);
    }

    private static Http2Frame serverSettingsFrame(Http2Settings settings) {
        return settingsFrame(false, toSettingsMap(settings));
    }

    private static Map<Integer, Long> toSettingsMap(Http2Settings settings) {
        Map<Integer, Long> result = new LinkedHashMap<>();
        if (settings == null) {
            return result;
        }

        if (settings.headerTableSize() != 4096) {
            result.put(Http2Settings.SETTINGS_HEADER_TABLE_SIZE, settings.headerTableSize());
        }
        if (!settings.enablePush()) {
            result.put(Http2Settings.SETTINGS_ENABLE_PUSH, 0L);
        }
        if (settings.maxConcurrentStreams() != Long.MAX_VALUE) {
            result.put(Http2Settings.SETTINGS_MAX_CONCURRENT_STREAMS, settings.maxConcurrentStreams());
        }
        if (settings.initialWindowSize() != 65535) {
            result.put(Http2Settings.SETTINGS_INITIAL_WINDOW_SIZE, (long) settings.initialWindowSize());
        }
        if (settings.maxFrameSize() != DEFAULT_MAX_FRAME_SIZE) {
            result.put(Http2Settings.SETTINGS_MAX_FRAME_SIZE, (long) settings.maxFrameSize());
        }
        if (settings.maxHeaderListSize() != Long.MAX_VALUE) {
            result.put(Http2Settings.SETTINGS_MAX_HEADER_LIST_SIZE, settings.maxHeaderListSize());
        }
        if (settings.enableConnectProtocol()) {
            result.put(Http2Settings.SETTINGS_ENABLE_CONNECT_PROTOCOL, 1L);
        }

        return result;
    }

    private static Http2Frame pingFrame(boolean ack, byte[] opaqueData) {
        if (opaqueData == null || opaqueData.length != 8) {
            String msg = "HTTP/2: ping payload must be exactly 8 bytes";
            throw new HttpProtocolConnectionException(Http2ErrorCode.PROTOCOL_ERROR, msg);
        } else {
            return Http2Frame.ping(ack ? Http2Flags.ACK : Http2Flags.NONE, opaqueData.clone());
        }
    }

    private static Http2Frame resetStreamFrame(long streamId, long errorCode) {
        return Http2Frame.rstStream(streamId, int32(errorCode));
    }

    private static Http2Frame priorityFrame(long streamId, long streamDependency, int weight, boolean exclusive) {
        if (streamId <= 0) {
            String msg = "HTTP/2: PRIORITY streamId must be positive";
            throw new HttpProtocolConnectionException(streamId, Http2ErrorCode.PROTOCOL_ERROR, msg);
        }
        if (streamDependency < 0) {
            String msg = "HTTP/2: PRIORITY streamDependency must be non-negative";
            throw new HttpProtocolConnectionException(streamId, Http2ErrorCode.PROTOCOL_ERROR, msg);
        }
        if (streamDependency == streamId) {
            String msg = "HTTP/2: PRIORITY stream cannot depend on itself";
            throw new HttpProtocolStreamException(streamId, Http2ErrorCode.PROTOCOL_ERROR, msg);
        }
        if (weight < 1 || weight > 256) {
            String msg = "HTTP/2: PRIORITY weight must be between 1 and 256";
            throw new HttpProtocolStreamException(streamId, Http2ErrorCode.PROTOCOL_ERROR, msg);
        }

        byte[] payload = new byte[5];
        int wireDependency = Http2Frame.requireWireStreamId(streamDependency);
        long encodedDependency = exclusive ? (((long) wireDependency) | 0x80000000L) : wireDependency;
        write32Bits(payload, 0, encodedDependency);
        payload[4] = (byte) (weight - 1);
        return Http2Frame.priority(streamId, payload);
    }

    private static Http2Frame goawayFrame(long lastStreamId, long errorCode, byte[] debugData, int maxFrameSize) {
        int debugLength = debugData == null ? 0 : Math.min(debugData.length, maxFrameSize - 8);
        byte[] payload = new byte[8 + debugLength];
        Http2Frame.writeWireStreamId(payload, lastStreamId);
        write32Bits(payload, 4, errorCode);
        if (debugLength > 0) {
            System.arraycopy(debugData, 0, payload, 8, debugLength);
        }
        return Http2Frame.goaway(payload);
    }

    private static long normalizeResetErrorCode(long code) {
        if (code == Http2ResetEvent.CANCEL) {
            return Http2ErrorCode.CANCEL;
        } else if (code == Http2ResetEvent.INTERNAL_ERROR) {
            return Http2ErrorCode.INTERNAL_ERROR;
        } else if (code == Http2ResetEvent.REFUSED) {
            return Http2ErrorCode.REFUSED_STREAM;
        } else {
            return code < 0 ? Http2ErrorCode.INTERNAL_ERROR : code;
        }
    }

    private static void write32Bits(byte[] target, int offset, long value) {
        target[offset] = (byte) ((value >> 24) & 0xFF);
        target[offset + 1] = (byte) ((value >> 16) & 0xFF);
        target[offset + 2] = (byte) ((value >> 8) & 0xFF);
        target[offset + 3] = (byte) (value & 0xFF);
    }

    private static byte[] int32(long value) {
        byte[] payload = new byte[4];
        write32Bits(payload, 0, value);
        return payload;
    }

    private static long resolveErrorCode(long errorCode, long fallback) {
        return errorCode >= 0 ? errorCode : fallback;
    }

    private static byte[] buildDebugData(HttpProtocolException protocolError) {
        String message = protocolError.getMessage();
        return message == null ? null : message.getBytes(StandardCharsets.UTF_8);
    }

}
