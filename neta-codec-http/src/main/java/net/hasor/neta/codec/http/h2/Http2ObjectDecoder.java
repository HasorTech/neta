/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.nio.charset.StandardCharsets;
import java.util.List;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.http.*;

/**
 * Reassembles HTTP/2 frames into staged {@link HttpObject} instances and HTTP/2 events.
 * <p>
 * This decoder implements the HTTP/2 message-layer state machine. It typically sits behind
 * {@link Http2FrameDecoder} and is responsible for reassembling HEADERS, DATA, CONTINUATION, and
 * related frames into a downstream-consumable {@link HttpObject} stream while translating control
 * semantics such as PING, GOAWAY, RST_STREAM, PRIORITY, and PUSH_PROMISE into HTTP/2 events.
 * <p>
 * A single stream usually appears downstream as an ordered object flow:
 * <pre>
 *   [HttpRequest/HttpResponse] -> [HttpHeaders]* -> [LastHttpHeaders] -> [HttpContent]* -> [LastHttpContent]
 * </pre>
 * HEADERS establishes the start line and header block, while DATA produces content objects.
 * Control frames are not forwarded directly as downstream messages; they are consumed by the
 * protocol layer or converted into corresponding HTTP/2 events.
 * <p>
 * Typical usage:
 * <pre>
 *   ctx.addLastDecoder("h2-frame", new Http2FrameDecoder(true));
 *   ctx.addLastDecoder("h2-object", new Http2ObjectDecoder(true));
 *   ctx.addLast("handler", httpHandler);
 * </pre>
 * <p>
 * Pipeline view:
 * <pre>
 *   socket bytes
 *      -> Http2FrameDecoder
 *      -> Http2Frame
 *      -> Http2ObjectDecoder
 *      -> HttpObject + Http2 events
 *      -> business handler
 * </pre>
 * <p>
 * This layer also maintains stream lifecycle state, header-block reassembly, HPACK decoding,
 * WINDOW_UPDATE feedback, and message-layer protocol error handling.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-03-25
 */
class Http2ObjectDecoder implements ProtoHandler<Http2Frame, HttpObject> {
    private static final Logger        logger = Logger.getLogger(Http2ObjectDecoder.class);
    private final        boolean       serverMode;
    private final        Http2Settings localSettings;
    private final        int           maxHeaderBlockSize;
    boolean ignoreResponseTe;

    public Http2ObjectDecoder(boolean serverMode) {
        this(serverMode, Http2Settings.defaultLocalSettings(serverMode));
    }

    public Http2ObjectDecoder(boolean serverMode, Http2Settings localSettings) {
        this.serverMode = serverMode;
        this.localSettings = localSettings != null ? new Http2Settings(localSettings) : Http2Settings.defaultLocalSettings(serverMode);
        // HPACK Huffman codes can use 30 bits per octet; allow framing integers and table updates too.
        long fieldLimit = Math.min(Integer.MAX_VALUE, this.localSettings.maxHeaderListSize());
        this.maxHeaderBlockSize = (int) Math.min(Integer.MAX_VALUE, fieldLimit * 4 + 32);
    }

    @Override
    public void onInit(String name, int poolSize, ProtoContext context) {
        if (context.rootContext(Http2ContextImpl.class) == null) {
            new Http2ContextImpl(this.serverMode, this.localSettings).attach(context);
        }
    }

    @Override
    public void onActive(ProtoContext context) {
        Http2ContextImpl.require(context).activate(context);
    }

    @Override
    public boolean onEvent(ProtoContext context, SoEvent event) {
        if (event.getData() instanceof SoInputCloseEvent) {
            ((SoInputCloseEvent) event.getData()).defer();
            context.context(Http2DecoderContent.class).beginInputClose();
            return false;
        }
        try {
            return this.handleEvent(context, event);
        } catch (HttpProtocolConnectionException error) {
            this.handleConnectionError(context, error);
            return false;
        }
    }

    private boolean handleEvent(ProtoContext context, SoEvent event) {
        if (event.getEventType() == Http2DecoderContent.class) {
            Http2DecoderContent state = context.context(Http2DecoderContent.class);
            if (event.getData() == state) {
                if (state.drainConsumedBytes()) {
                    context.flush();
                }
                return false;
            }
        }
        if (event.getEventType() == Http2ReceivedContent.class) {
            Http2ReceivedContent content = (Http2ReceivedContent) event.getData();
            Http2DecoderContent state = context.context(Http2DecoderContent.class);
            return !content.returnCredit(state, context);
        }
        return true;
    }

    private ProtoStatus processMessage(ProtoContext context, ProtoRcvQueue<Http2Frame> src, ProtoSndQueue<HttpObject> dst) throws Throwable {
        Http2DecoderContent state = context.context(Http2DecoderContent.class);
        if (state.receiveFailed()) {
            return ProtoStatus.Abort;
        }

        this.drainReceived(context, state, dst);
        while (src.hasMore()) {
            Http2Frame frame = src.takeMessage();
            if (frame == null) {
                continue;
            }

            if (!state.isPrefaceReceived()) {
                state.markPrefaceReceived();
            }
            if (state.hasOpenHeaderBlock() && (frame.type() != Http2FrameType.CONTINUATION || frame.streamId() != state.openHeaderBlockStreamId())) {
                throw new HttpProtocolConnectionException(Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: expected CONTINUATION for the open header block");
            }

            if (context.getConfig().isPrintLog()) {
                int type = frame.type();
                int flags = frame.flags();
                long streamId = frame.streamId();
                int payloadLength = frame.payloadLength();
                long channelID = context.getChannel().getChannelId();
                logger.info("[H2-RCV] ch=" + channelID + " " + Http2FrameType.name(type) +//
                        " flags=" + Http2Flags.describe(type, flags) + //
                        " stream=" + streamId + //
                        " len=" + payloadLength);
            }

            try {
                switch (frame.type()) {
                    case Http2FrameType.DATA:
                        processDataFrame(state, context, dst, frame);
                        break;
                    case Http2FrameType.HEADERS:
                        processHeadersFrame(state, context, dst, frame);
                        break;
                    case Http2FrameType.PRIORITY:
                        processPriorityFrame(state, context, frame);
                        break;
                    case Http2FrameType.RST_STREAM:
                        processRstStream(state, context, dst, frame);
                        break;
                    case Http2FrameType.SETTINGS:
                        processSettings(state, context, frame);
                        break;
                    case Http2FrameType.PUSH_PROMISE:
                        processPushPromiseFrame(state, context, frame);
                        break;
                    case Http2FrameType.PING:
                        processPing(state, context, frame);
                        break;
                    case Http2FrameType.GOAWAY:
                        processGoaway(state, context, dst, frame);
                        break;
                    case Http2FrameType.WINDOW_UPDATE:
                        processWindowUpdate(state, context, frame);
                        break;
                    case Http2FrameType.CONTINUATION:
                        processContinuationFrame(state, context, dst, frame);
                        break;
                    default:
                        break;
                }
            } catch (HttpProtocolStreamException e) {
                this.handleStreamError(context, e);
            }
            this.drainReceived(context, state, dst);
        }

        return ProtoStatus.Next;
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Http2Frame> src, ProtoSndQueue<HttpObject> dst) throws Throwable {
        Http2DecoderContent state = context.context(Http2DecoderContent.class);
        // RFC 9113 Section 6.5.3: enforced lazily on the next activity, no scheduler needed.
        if (state != null) {
            state.checkSettingsTimeout();
        }
        if (state == null || !state.inputClosing()) {
            return this.processMessage(context, src, dst);
        }

        ProtoStatus status = this.processMessage(context, src, dst);
        if (status == ProtoStatus.Abort || src.hasMore()) {
            return status;
        }

        state.endInput();
        if (state.hasOpenHeaderBlock()) {
            throw new HttpProtocolConnectionException(Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: incomplete header block at end of input");
        }

        if (!(state.hasPendingReceived())) {
            context.fireEventRcv(SoInputCloseEvent.class, SoInputCloseEvent.INSTANCE);
        }
        return ProtoStatus.Next;
    }

    @Override
    public void onClose(ProtoContext context) {
        Http2DecoderContent state = context.context(Http2DecoderContent.class);
        if (state != null) {
            state.releaseAll();
        }
    }

    @Override
    public ProtoStatus onError(ProtoContext context, Throwable e, ProtoExceptionHolder eh) {
        if (!(e instanceof HttpProtocolStreamException) && !(e instanceof HttpProtocolConnectionException)) {
            return ProtoStatus.Next;
        }

        HttpProtocolException protocolError = (HttpProtocolException) e;
        if (protocolError instanceof HttpProtocolStreamException && protocolError.getStreamId() > 0) {
            try {
                handleStreamError(context, protocolError);
                eh.clear();
                return ProtoStatus.Next;
            } catch (HttpProtocolConnectionException overflow) {
                protocolError = overflow;
            }
        }

        eh.clear();
        this.handleConnectionError(context, protocolError);
        return ProtoStatus.Stop;
    }

    private void handleConnectionError(ProtoContext context, HttpProtocolException protocolError) {
        Http2DecoderContent state = context.context(Http2DecoderContent.class);
        if (state != null) {
            state.failReceiving();
        }
        long lastAcceptedStreamId = state != null ? state.lastEmittedStreamId() : 0;
        String message = protocolError.getMessage();
        byte[] debugData = message == null ? null : message.getBytes(StandardCharsets.UTF_8);

        long errorCode = resolveErrorCode(protocolError.errorCode(), Http2ErrorCode.INTERNAL_ERROR);
        if (state == null || !state.controlOverflow()) {
            try {
                if (state != null) {
                    state.recordSentGoaway(lastAcceptedStreamId);
                }
                this.sendControlFrame(context, goAwayFrame(lastAcceptedStreamId, errorCode, debugData));
            } catch (HttpProtocolConnectionException overflow) {
                if (state == null || !state.controlOverflow()) {
                    throw overflow;
                }
            }
        }
        if (state != null && state.controlOverflow()) {
            errorCode = Http2ErrorCode.ENHANCE_YOUR_CALM;
        }
        this.fireEvent(context, Http2GoawayEvent.class, new Http2GoawayEvent(0, lastAcceptedStreamId, errorCode, debugData).remote(false));

        // A saturated sender cannot drain a graceful close or safely insert GOAWAY into a header block.
        if (state != null && state.controlOverflow()) {
            context.getChannel().closeNow();
        } else {
            context.getChannel().close();
        }
    }

    //

    private void processDataFrame(Http2DecoderContent state, ProtoContext context, ProtoSndQueue<HttpObject> dst, Http2Frame frame) {
        int flags = frame.flags();
        long streamId = frame.streamId();
        byte[] payload = frame.payload();
        int offset = frame.payloadOffset();
        int payloadLength = frame.payloadLength();
        if (streamId == 0) {
            throw new HttpProtocolConnectionException(Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: DATA must use a nonzero stream");
        }

        int dataLength = payloadLength;
        if (Http2Flags.padded(flags)) {
            if (payloadLength < 1) {
                throw new HttpProtocolConnectionException(streamId, Http2ErrorCode.FRAME_SIZE_ERROR, "HTTP/2: DATA frame with PADDED flag must include pad length");
            }

            int padLength = payload[offset++] & 0xff;
            dataLength = payloadLength - 1 - padLength;
            if (dataLength < 0) {
                throw new HttpProtocolConnectionException(streamId, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: DATA frame padding exceeds payload");
            }
        }

        state.receiveConnectionBytes(payloadLength);
        if (state.discardAfterSentGoaway(streamId)) {
            state.consumeReceivedBytes(null, payloadLength);
            return;
        }

        Http2Stream stream = state.getStream(streamId);
        if (state.isIdleOnWire(streamId) || (stream != null && (stream.state() == Http2StreamState.RESERVED_LOCAL || stream.state() == Http2StreamState.RESERVED_REMOTE))) {
            throw new HttpProtocolConnectionException(Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: DATA on an idle or reserved stream");
        }
        if (stream == null || stream.state() == Http2StreamState.CLOSED || stream.isRejectingInitialFields()) {
            if (stream != null && stream.isRejectingInitialFields() && Http2Flags.endStream(flags)) {
                stream.markRemoteHalfClosed();
            }
            if (stream != null && stream.state() == Http2StreamState.CLOSED && stream.isClosedAfterRemoteEnd() && !stream.isClosedByReset()) {
                // RFC 9113 Section 5.1: frames after END_STREAM on a closed stream are a connection error.
                throw new HttpProtocolConnectionException(Http2ErrorCode.STREAM_CLOSED, "HTTP/2: DATA received on a stream closed by END_STREAM");
            }
            state.consumeReceivedBytes(null, payloadLength);
            return;
        }
        if (!stream.canReceiveData()) {
            state.consumeReceivedBytes(null, payloadLength);
            throw new HttpProtocolStreamException(streamId, Http2ErrorCode.STREAM_CLOSED, "HTTP/2: DATA received on a non-receiving stream");
        }
        if (!stream.isInitialHeadersEmitted()) {
            state.consumeReceivedBytes(null, payloadLength);
            throw new HttpProtocolStreamException(streamId, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: DATA before final response headers");
        }

        state.receiveStreamBytes(stream, payloadLength);
        state.consumeReceivedBytes(stream, payloadLength - dataLength);

        boolean endStream = Http2Flags.endStream(flags);
        try {
            stream.receiveContent(dataLength, endStream);
        } catch (HttpProtocolStreamException e) {
            state.consumeReceivedBytes(null, dataLength);
            throw e;
        }
        if (dataLength > 0 || endStream) {
            ByteBuf content = dataLength == 0 ? ByteBuf.EMPTY : context.byteBufAllocator().buffer(dataLength);
            if (dataLength > 0) {
                content.writeBytes(payload, offset, dataLength);
                content.markWriter();
            }
            HttpContent message = endStream ? new Http2ReceivedContent.Last(content, (NetChannel) context.getChannel(), state, stream, dataLength) : new Http2ReceivedContent(content, (NetChannel) context.getChannel(), state, stream, dataLength);
            state.setLastEmittedStreamId(streamId);
            if (endStream) {
                state.offerResponseStreamId(streamId);
                stream.markRemoteHalfClosed();
            }
            this.offerReceived(context, state, dst, message);
        }
    }

    private void processHeadersFrame(Http2DecoderContent state, ProtoContext context, ProtoSndQueue<HttpObject> dst, Http2Frame frame) {
        int flags = frame.flags();
        long streamId = frame.streamId();
        byte[] payload = frame.payload();
        int payloadOffset = frame.payloadOffset();
        int payloadLength = frame.payloadLength();
        int headerBlockLength = payloadLength;
        if (streamId == 0) {
            throw new HttpProtocolConnectionException(Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: HEADERS must use a nonzero stream");
        }

        int requiredLength = (Http2Flags.padded(flags) ? 1 : 0) + (Http2Flags.priority(flags) ? 5 : 0);
        if (payloadLength < requiredLength) {
            throw new HttpProtocolConnectionException(streamId, Http2ErrorCode.FRAME_SIZE_ERROR, "HTTP/2: HEADERS frame is missing mandatory fields");
        }

        if (Http2Flags.padded(flags)) {
            int padLength = payload[payloadOffset] & 0xFF;
            payloadOffset += 1;
            headerBlockLength = payloadLength - 1 - padLength;
        }
        if (Http2Flags.priority(flags)) {
            payloadOffset += 5;
            headerBlockLength -= 5;
        }

        if (headerBlockLength < 0) {
            String msg = "HTTP/2: HEADERS frame padding exceeds payload";
            throw new HttpProtocolConnectionException(streamId, Http2ErrorCode.PROTOCOL_ERROR, msg);
        }

        this.checkHeaderBlockLength(headerBlockLength);
        long errorCode = state.receiveHeaders(streamId);
        if (Http2Flags.endHeaders(flags)) {
            this.finishHeaders(state, context, dst, streamId, payload, payloadOffset, headerBlockLength, Http2Flags.endStream(flags), errorCode);
        } else {
            ByteBuf headerBlock = this.newHeaderBlock(context, payload, payloadOffset, headerBlockLength);
            state.openHeaderBlockOn(streamId, Http2FrameType.HEADERS, -1, headerBlock, Http2Flags.endStream(flags), errorCode);
        }
    }

    private void finishHeaders(Http2DecoderContent state, ProtoContext context, ProtoSndQueue<HttpObject> dst, long streamId, byte[] payload, int offset, int length, boolean endStream, long errorCode) {
        Http2Stream stream = state.getStream(streamId);
        if (state.discardAfterSentGoaway(streamId)) {
            this.discardHeaders(state, payload, offset, length);
            return;
        }
        if (stream != null && stream.isRejectingInitialFields()) {
            this.discardHeaders(state, payload, offset, length);
            return;
        }
        boolean noStreamErrorTarget = errorCode >= 0 || stream == null;
        if (noStreamErrorTarget || stream.state() == Http2StreamState.CLOSED || stream.state() == Http2StreamState.IDLE) {
            // Rejected and canceled streams still share the connection's compression context.
            this.discardHeaders(state, payload, offset, length);
            if (errorCode >= 0) {
                throw new HttpProtocolStreamException(streamId, errorCode, "HTTP/2: HEADERS rejected by stream state or concurrency limit");
            }
            if (stream != null && stream.state() == Http2StreamState.CLOSED && stream.isClosedAfterRemoteEnd() && !stream.isClosedByReset()) {
                // RFC 9113 Section 5.1: frames after END_STREAM on a closed stream are a connection error.
                throw new HttpProtocolConnectionException(Http2ErrorCode.STREAM_CLOSED, "HTTP/2: HEADERS received on a stream closed by END_STREAM");
            }

            return;
        }

        Http2MessageFields fields = Http2MessageFields.acquireInbound(stream, this.serverMode, this.localSettings.enableConnectProtocol());
        try {
            fields.ignoreResponseTe = this.ignoreResponseTe;
            HttpHeaders headers;
            try {
                headers = this.decodeHeaders(state, payload, offset, length, fields);
            } catch (HttpProtocolStreamException error) {
                Http2EncoderContent encoder = context.context(Http2EncoderContent.class);
                boolean outsideInitialServerHeaders = !this.serverMode || stream.isInitialHeadersEmitted();
                if (outsideInitialServerHeaders || !fields.hasInvalidFieldSyntax() || encoder == null) {
                    throw error;
                }

                stream.rejectInitialFields();
                if (endStream) {
                    stream.markRemoteHalfClosed();
                }
                encoder.offerControl(state, new Http2EncoderContent.PendingRequestRejection(streamId));
                context.flush();
                return;
            }
            emitHeaders(state, context, dst, stream, streamId, headers, fields, endStream);
        } finally {
            fields.recycleInbound();
        }
    }

    private void processPriorityFrame(Http2DecoderContent state, ProtoContext context, Http2Frame frame) {
        long streamId = frame.streamId();
        if (streamId == 0) {
            throw new HttpProtocolConnectionException(Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: PRIORITY must use a nonzero stream");
        }
        if (frame.payloadLength() != 5) {
            this.rejectPriority(state, streamId, Http2ErrorCode.FRAME_SIZE_ERROR, "HTTP/2: PRIORITY frame must be 5 bytes");
            return;
        }
        if (state.discardAfterSentGoaway(streamId)) {
            return;
        }

        byte[] payload = frame.payload();
        int payloadOffset = frame.payloadOffset();
        int rawDependency = Http2Frame.readInt(payload, payloadOffset);
        boolean exclusive = (rawDependency & 0x80000000) != 0;
        long streamDependency = Http2Frame.decodeWireStreamId(rawDependency);
        if (streamDependency == streamId) {
            String msg = "HTTP/2: PRIORITY frame cannot depend on itself for stream " + streamId;
            this.rejectPriority(state, streamId, Http2ErrorCode.PROTOCOL_ERROR, msg);
            return;
        }

        int weight = (payload[payloadOffset + 4] & 0xFF) + 1;
        this.fireEvent(context, Http2PriorityEvent.class, new Http2PriorityEvent(streamId, streamDependency, weight, exclusive).remote(true));
    }

    private void rejectPriority(Http2DecoderContent state, long streamId, long errorCode, String message) {
        // PRIORITY does not open an idle stream, so a reset cannot be sent for it.
        if (state.isIdleOnWire(streamId)) {
            throw new HttpProtocolConnectionException(streamId, errorCode, message);
        }

        // A closed stream cannot be reset in response to another malformed PRIORITY.
        Http2Stream stream = state.getStream(streamId);
        if (stream != null && stream.state() != Http2StreamState.CLOSED && stream.state() != Http2StreamState.IDLE) {
            throw new HttpProtocolStreamException(streamId, errorCode, message);
        }
    }

    private void processRstStream(Http2DecoderContent state, ProtoContext context, ProtoSndQueue<HttpObject> dst, Http2Frame frame) {
        long streamId = frame.streamId();
        byte[] payload = frame.payload();
        int payloadOffset = frame.payloadOffset();
        int payloadLength = frame.payloadLength();
        if (payloadLength != 4) {
            String msg = "HTTP/2: RST_STREAM frame must be 4 bytes, got " + payloadLength;
            throw new HttpProtocolConnectionException(streamId, Http2ErrorCode.FRAME_SIZE_ERROR, msg);
        }
        if (state.discardAfterSentGoaway(streamId)) {
            return;
        }

        long errorCode = Integer.toUnsignedLong(Http2Frame.readInt(payload, payloadOffset));
        Http2Stream stream = state.getStream(streamId);
        if (streamId == 0 || state.isIdleOnWire(streamId)) {
            throw new HttpProtocolConnectionException(Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: RST_STREAM on an idle stream");
        }
        if (stream == null || stream.state() == Http2StreamState.CLOSED) {
            return;
        }
        if (!this.serverMode && errorCode == Http2ErrorCode.NO_ERROR && stream.state() == Http2StreamState.HALF_CLOSED_REMOTE) {
            // Stop the remaining upload without discarding the complete response (RFC 9113, 8.1).
            stream.markClosedByReset();
            stream.state(Http2StreamState.CLOSED);
            stream.release();
            state.removeFromResponseQueue(streamId);
            state.retireCompletedStream(stream);
            this.fireEvent(context, Http2ResetEvent.class, new Http2ResetEvent(streamId, errorCode, true).remote(true));
            return;
        }

        // CVE-2023-44487 mitigation: a peer that resets streams at an extreme rate is closed
        // with ENHANCE_YOUR_CALM before the reset storm starves the connection budget.
        if (this.serverMode && this.recordRemoteResetAndCheckThrottle(state)) {
            throw new HttpProtocolConnectionException(Http2ErrorCode.ENHANCE_YOUR_CALM, "HTTP/2: reset rate exceeds the rapid-reset throttle");
        }
        boolean terminal = this.shouldEmitResetTerminal(stream);
        state.closeStream(streamId);
        state.removeFromResponseQueue(streamId);
        if (terminal) {
            this.offerReceived(context, state, dst, this.newResetLastContent(streamId, errorCode));
        }

        this.fireEvent(context, Http2ResetEvent.class, new Http2ResetEvent(streamId, errorCode).remote(true));
    }

    /**
     * Tracks inbound RST_STREAM timestamps over a one-minute sliding window; more than 200
     * resets inside the window is treated as a rapid-reset attack.
     */
    private boolean recordRemoteResetAndCheckThrottle(Http2DecoderContent state) {
        long now = System.nanoTime();
        java.util.ArrayDeque<Long> window = this.remoteResetTimes;
        while (!window.isEmpty() && now - window.peekFirst() > RESET_WINDOW_NANOS) {
            window.pollFirst();
        }
        window.addLast(now);
        return window.size() > RESET_THROTTLE_LIMIT;
    }

    private final        java.util.ArrayDeque<Long> remoteResetTimes     = new java.util.ArrayDeque<>();
    private static final long                       RESET_WINDOW_NANOS   = java.util.concurrent.TimeUnit.MINUTES.toNanos(1);
    /** Well above legitimate bulk cancellations (thousands), far below attack rates (per second). */
    private static final int                        RESET_THROTTLE_LIMIT = 8000;

    private void processSettings(Http2DecoderContent state, ProtoContext context, Http2Frame frame) {
        if (frame.streamId() != 0) {
            throw new HttpProtocolConnectionException(Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: SETTINGS must use stream zero");
        }

        int flags = frame.flags();
        byte[] payload = frame.payload();
        int payloadOffset = frame.payloadOffset();
        int payloadLength = frame.payloadLength();
        if (Http2Flags.ack(flags)) {
            if (payloadLength != 0) {
                String msg = "HTTP/2: SETTINGS ACK frame must have an empty payload";
                throw new HttpProtocolConnectionException(frame.streamId(), Http2ErrorCode.FRAME_SIZE_ERROR, msg);
            }

            state.acknowledgeLocalSettings();
            return;
        }

        if (payloadLength % 6 != 0) {
            String msg = "HTTP/2: SETTINGS frame length must be a multiple of 6";
            throw new HttpProtocolConnectionException(frame.streamId(), Http2ErrorCode.FRAME_SIZE_ERROR, msg);
        }

        Http2Settings.forEachEntry(payload, payloadOffset, payloadLength, state::applyRemoteSetting);
        state.markSettingsAckPending();
    }

    private void processPushPromiseFrame(Http2DecoderContent state, ProtoContext context, Http2Frame frame) {
        int flags = frame.flags();
        long streamId = frame.streamId();
        byte[] payload = frame.payload();
        int payloadOffset = frame.payloadOffset();
        int payloadLength = frame.payloadLength();
        if (this.serverMode) {
            String msg = "HTTP/2: server endpoint must not receive PUSH_PROMISE frames";
            throw new HttpProtocolConnectionException(streamId, Http2ErrorCode.PROTOCOL_ERROR, msg);
        }
        if (state.localPushDisabledAndAcknowledged()) {
            throw new HttpProtocolConnectionException(streamId, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: PUSH_PROMISE received after disabling push was acknowledged");
        }

        Http2Stream parentStream = state.getStream(streamId);
        if ((streamId & 1) == 0 || state.isIdleOnWire(streamId)) {
            String msg = "HTTP/2: PUSH_PROMISE frame received before HEADERS on stream " + streamId;
            throw new HttpProtocolConnectionException(streamId, Http2ErrorCode.PROTOCOL_ERROR, msg);
        }
        Http2StreamState parentState = parentStream == null ? Http2StreamState.CLOSED : parentStream.state();
        boolean parentOpenForPush = parentState == Http2StreamState.OPEN || parentState == Http2StreamState.HALF_CLOSED_LOCAL;
        if (!parentOpenForPush && !state.hasSentResetForPushParent(streamId)) {
            String msg = "HTTP/2: PUSH_PROMISE frame must target a stream in open or half-closed(local) state, got " + parentState + " for stream " + streamId;
            throw new HttpProtocolConnectionException(streamId, Http2ErrorCode.PROTOCOL_ERROR, msg);
        }

        int offset = payloadOffset;
        int headerBlockLength = payloadLength;
        int requiredLength = 4 + (Http2Flags.padded(flags) ? 1 : 0);
        if (payloadLength < requiredLength) {
            throw new HttpProtocolConnectionException(streamId, Http2ErrorCode.FRAME_SIZE_ERROR, "HTTP/2: PUSH_PROMISE frame is missing mandatory fields");
        }

        if (Http2Flags.padded(flags)) {
            int padLength = payload[offset] & 0xFF;
            offset += 1;
            headerBlockLength = payloadLength - 1 - padLength;
        }
        if (headerBlockLength < 4) {
            String msg = "HTTP/2: PUSH_PROMISE frame padding overlaps mandatory fields";
            throw new HttpProtocolConnectionException(streamId, Http2ErrorCode.PROTOCOL_ERROR, msg);
        }

        long promisedStreamId = Http2Frame.decodeWireStreamId(Http2Frame.readInt(payload, offset));
        if (promisedStreamId == 0) {
            String msg = "HTTP/2: PUSH_PROMISE promised stream id must be non-zero";
            throw new HttpProtocolConnectionException(streamId, Http2ErrorCode.PROTOCOL_ERROR, msg);
        }
        if ((promisedStreamId & 1) != 0) {
            String msg = "HTTP/2: PUSH_PROMISE promised stream id must be server-initiated, got " + promisedStreamId;
            throw new HttpProtocolConnectionException(promisedStreamId, Http2ErrorCode.PROTOCOL_ERROR, msg);
        }

        long lastRemoteInitiatedStreamId = state.lastRemoteInitiatedStreamId();
        if (promisedStreamId <= lastRemoteInitiatedStreamId) {
            String msg = "HTTP/2: PUSH_PROMISE promised stream id must be greater than prior remote stream ids, got " + promisedStreamId + " after " + lastRemoteInitiatedStreamId;
            throw new HttpProtocolConnectionException(promisedStreamId, Http2ErrorCode.PROTOCOL_ERROR, msg);
        }

        this.checkHeaderBlockLength(headerBlockLength - 4);
        Http2Stream promisedStream = state.getStream(promisedStreamId);
        if (promisedStream != null && promisedStream.state() != Http2StreamState.IDLE) {
            String msg = "HTTP/2: PUSH_PROMISE promised stream " + promisedStreamId + " is not idle";
            throw new HttpProtocolConnectionException(promisedStreamId, Http2ErrorCode.PROTOCOL_ERROR, msg);
        }

        boolean discarded = state.discardAfterSentGoaway(promisedStreamId);
        long errorCode = discarded || state.hasPushReservationCapacity() ? -1 : Http2ErrorCode.ENHANCE_YOUR_CALM;
        state.recordRemoteStreamOpened(promisedStreamId);
        if (!discarded && errorCode < 0) {
            state.getOrCreateStream(promisedStreamId).state(Http2StreamState.RESERVED_REMOTE);
        }

        offset += 4;
        headerBlockLength -= 4;
        if (Http2Flags.endHeaders(flags)) {
            this.finishPushPromise(state, context, streamId, promisedStreamId, payload, offset, headerBlockLength, errorCode);
        } else {
            ByteBuf headerBlock = this.newHeaderBlock(context, payload, offset, headerBlockLength);
            state.openHeaderBlockOn(streamId, Http2FrameType.PUSH_PROMISE, promisedStreamId, headerBlock, false, errorCode);
        }
    }

    private void finishPushPromise(Http2DecoderContent state, ProtoContext context, long parentId, long promisedId, byte[] block, int offset, int length, long errorCode) {
        if (state.discardAfterSentGoaway(promisedId)) {
            this.discardHeaders(state, block, offset, length);
            return;
        }

        Http2Stream parent = state.getStream(parentId);
        if (parent != null && parent.state() != Http2StreamState.CLOSED && parent.isTunnelEstablished()) {
            // Refusing the push must still advance the connection-wide compression state.
            this.discardHeaders(state, block, offset, length);
            this.handleStreamError(context, new HttpProtocolStreamException(promisedId, Http2ErrorCode.CANCEL, "HTTP/2: push refused on a connected stream"));
            throw new HttpProtocolStreamException(parentId, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: PUSH_PROMISE on a connected stream");
        }

        Http2MessageFields fields = new Http2MessageFields(promisedId, true, false, false);
        HttpHeaders headers = this.decodeHeaders(state, block, offset, length, fields);
        if (errorCode >= 0) {
            headers.release();
            throw new HttpProtocolStreamException(promisedId, errorCode, "HTTP/2: too many reserved push streams");
        }

        Http2Stream promised = state.getStream(promisedId);
        if (promised == null || promised.state() == Http2StreamState.CLOSED) {
            headers.release();
            return;
        }
        if (parent == null || parent.state() == Http2StreamState.CLOSED) {
            headers.release();
            throw new HttpProtocolStreamException(promisedId, Http2ErrorCode.CANCEL, "HTTP/2: push promise on a closed parent stream");
        }

        try {
            fields.finishPushPromise();
        } catch (RuntimeException | Error e) {
            headers.release();
            throw e;
        }
        promised.recordRequestMethod(fields.method);
        state.setLastEmittedStreamId(promisedId);
        this.fireEvent(context, Http2PushPromiseEvent.class, Http2PushPromiseEvent.received(parentId, promisedId, headers));
    }

    private void processPing(Http2DecoderContent state, ProtoContext context, Http2Frame frame) {
        long streamId = frame.streamId();
        if (streamId != 0) {
            throw new HttpProtocolConnectionException(Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: PING must use stream zero");
        }

        int flags = frame.flags();
        byte[] payload = frame.payload();
        int payloadOffset = frame.payloadOffset();
        if (frame.payloadLength() != 8) {
            String msg = "HTTP/2: PING frame must be 8 bytes, got " + frame.payloadLength();
            throw new HttpProtocolConnectionException(frame.streamId(), Http2ErrorCode.FRAME_SIZE_ERROR, msg);
        }

        byte[] copy = new byte[8];
        System.arraycopy(payload, payloadOffset, copy, 0, 8);
        if (!Http2Flags.ack(flags)) {
            state.offerPingAck(copy);
            return;
        }

        this.fireEvent(context, Http2PongEvent.class, Http2PongEvent.received(streamId, copy));
    }

    private void processGoaway(Http2DecoderContent state, ProtoContext context, ProtoSndQueue<HttpObject> dst, Http2Frame frame) {
        long streamId = frame.streamId();
        if (streamId != 0) {
            throw new HttpProtocolConnectionException(Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: GOAWAY must use stream zero");
        }

        byte[] payload = frame.payload();
        int payloadOffset = frame.payloadOffset();
        int payloadLength = frame.payloadLength();
        if (payloadLength < 8) {
            String msg = "HTTP/2: GOAWAY frame too short";
            throw new HttpProtocolConnectionException(streamId, Http2ErrorCode.FRAME_SIZE_ERROR, msg);
        }

        long lastStreamId = Http2Frame.decodeWireStreamId(Http2Frame.readInt(payload, payloadOffset));
        long errorCode = Integer.toUnsignedLong(Http2Frame.readInt(payload, payloadOffset + Integer.BYTES));

        List<Long> refusedStreams = state.receiveGoaway(lastStreamId);
        int debugLength = payloadLength - 8;
        byte[] debugData = new byte[Math.max(debugLength, 0)];
        if (debugLength > 0) {
            System.arraycopy(payload, payloadOffset + 8, debugData, 0, debugLength);
        }
        // Notify affected applications while their partitions still exist, before synthetic resets.
        this.fireEvent(context, Http2GoawayEvent.class, new Http2GoawayEvent(streamId, lastStreamId, errorCode, debugData).remote(true));
        for (long refusedStreamId : refusedStreams) {
            boolean terminal = this.shouldEmitResetTerminal(state.getStream(refusedStreamId));
            state.closeStream(refusedStreamId);
            state.removeFromResponseQueue(refusedStreamId);
            if (terminal) {
                this.offerReceived(context, state, dst, this.newResetLastContent(refusedStreamId, Http2ErrorCode.REFUSED_STREAM));
            }
            this.fireEvent(context, Http2ResetEvent.class, new Http2ResetEvent(refusedStreamId, Http2ErrorCode.REFUSED_STREAM).remote(true));
        }

    }

    private void processWindowUpdate(Http2DecoderContent state, ProtoContext context, Http2Frame frame) {
        long streamId = frame.streamId();
        byte[] payload = frame.payload();
        int payloadOffset = frame.payloadOffset();
        int payloadLength = frame.payloadLength();
        if (payloadLength != 4) {
            String msg = "HTTP/2: WINDOW_UPDATE frame must be 4 bytes";
            throw new HttpProtocolConnectionException(streamId, Http2ErrorCode.FRAME_SIZE_ERROR, msg);
        }
        if (state.discardAfterSentGoaway(streamId)) {
            return;
        }

        int increment = (int) Http2Frame.decodeWireStreamId(Http2Frame.readInt(payload, payloadOffset));
        state.incrementSendWindow(streamId, increment);
    }

    private void processContinuationFrame(Http2DecoderContent state, ProtoContext context, ProtoSndQueue<HttpObject> dst, Http2Frame frame) {
        int flags = frame.flags();
        long streamId = frame.streamId();
        byte[] payload = frame.payload();
        int payloadOffset = frame.payloadOffset();
        int payloadLength = frame.payloadLength();
        if (!state.hasOpenHeaderBlock()) {
            String msg = "HTTP/2: CONTINUATION frame without prior header block on stream " + streamId;
            throw new HttpProtocolConnectionException(streamId, Http2ErrorCode.PROTOCOL_ERROR, msg);
        }
        if (state.openHeaderBlockStreamId() != streamId) {
            String msg = "HTTP/2: CONTINUATION frame arrived on stream " + streamId + " while stream " + state.openHeaderBlockStreamId() + " owns the open header block";
            throw new HttpProtocolConnectionException(streamId, Http2ErrorCode.PROTOCOL_ERROR, msg);
        }

        ByteBuf headerBlock = state.openHeaderBlock();
        try {
            this.writeHeaderBlock(headerBlock, payload, payloadOffset, payloadLength);
        } catch (RuntimeException | Error failure) {
            state.closeOpenHeaderBlock();
            this.closeOnHeaderBlockFailure(context, failure);
            throw failure;
        }
        if (Http2Flags.endHeaders(flags)) {
            boolean endStream = state.openHeaderEndStream();
            long errorCode = state.openHeaderErrorCode();
            int openHeaderBlockType = state.openHeaderBlockType();
            long promisedStreamId = state.openPromisedStreamId();
            byte[] allHeaders;
            try {
                headerBlock.markWriter();
                int readable = headerBlock.readableBytes();
                allHeaders = new byte[readable];
                if (headerBlock.getBytes(0, allHeaders, 0, readable) != readable) {
                    throw new HttpProtocolConnectionException(Http2ErrorCode.INTERNAL_ERROR, "HTTP/2: incomplete compressed field block read");
                }
            } catch (RuntimeException | Error failure) {
                this.closeOnHeaderBlockFailure(context, failure);
                throw failure;
            } finally {
                state.closeOpenHeaderBlock();
            }

            if (openHeaderBlockType == Http2FrameType.PUSH_PROMISE) {
                this.finishPushPromise(state, context, streamId, promisedStreamId, allHeaders, 0, allHeaders.length, errorCode);
            } else {
                this.finishHeaders(state, context, dst, streamId, allHeaders, 0, allHeaders.length, endStream, errorCode);
            }
        }
    }

    private HttpHeaders decodeHeaders(Http2DecoderContent state, byte[] block, int offset, int length, Http2MessageFields fields) {
        try {
            return state.decodeHeaders(block, offset, length, fields);
        } catch (HttpHeaderTooLargeException failure) {
            throw headerListExceeded(failure);
        }
    }

    private void discardHeaders(Http2DecoderContent state, byte[] block, int offset, int length) {
        try {
            state.discardHeaders(block, offset, length);
        } catch (HttpHeaderTooLargeException failure) {
            throw headerListExceeded(failure);
        }
    }

    private static HttpProtocolConnectionException headerListExceeded(HttpHeaderTooLargeException failure) {
        // Aborting decompression leaves a partial shared dictionary; no stream may reuse it.
        return new HttpProtocolConnectionException(Http2ErrorCode.ENHANCE_YOUR_CALM, "HTTP/2: header list limit exceeded", failure);
    }

    private void checkHeaderBlockLength(long length) {
        if (length > this.maxHeaderBlockSize) {
            throw new HttpProtocolConnectionException(Http2ErrorCode.ENHANCE_YOUR_CALM, "HTTP/2: compressed field block limit exceeded");
        }
    }

    private ByteBuf newHeaderBlock(ProtoContext context, byte[] payload, int offset, int length) {
        int initial = Math.min(this.maxHeaderBlockSize, Math.max(256, length));
        ByteBuf block = null;

        try {
            block = context.byteBufAllocator().buffer(initial, this.maxHeaderBlockSize);
            this.writeHeaderBlock(block, payload, offset, length);
            return block;
        } catch (RuntimeException | Error failure) {
            if (block != null) {
                block.release();
            }
            this.closeOnHeaderBlockFailure(context, failure);
            throw failure;
        }
    }

    private void closeOnHeaderBlockFailure(ProtoContext context, Throwable failure) {
        if (failure instanceof HttpProtocolConnectionException) {
            return;
        }

        // Incomplete compression state cannot be reused, even when allocation fails before a block is installed.
        Http2DecoderContent state = context.context(Http2DecoderContent.class);
        try {
            state.failReceiving();
        } finally {
            context.getChannel().close();
        }
    }

    private void writeHeaderBlock(ByteBuf block, byte[] payload, int offset, int length) {
        this.checkHeaderBlockLength((long) block.writerIndex() + length);
        if (block.writeBytes(payload, offset, length) != length) {
            throw new HttpProtocolConnectionException(Http2ErrorCode.INTERNAL_ERROR, "HTTP/2: incomplete compressed field block write");
        }
    }

    private void emitHeaders(Http2DecoderContent state, ProtoContext context, ProtoSndQueue<HttpObject> dst, Http2Stream stream, long streamId, HttpHeaders headers, Http2MessageFields fields, boolean endStream) {
        try {
            if (stream.isTunnelEstablished()) {
                throw new HttpProtocolStreamException(streamId, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: HEADERS on a connected stream");
            }
            if (!stream.isInitialHeadersEmitted() && fields.status > 0 && fields.status < 200) {
                if (endStream) {
                    throw new HttpProtocolStreamException(streamId, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: informational response cannot end the stream");
                }

                DefaultFullHttpResponse information = HttpObjectUtils.newFullResponse(HttpVersion.HTTP_2_0, HttpStatus.valueOf(fields.status));
                try {
                    information.status(information.status(), fields.statusSensitive);
                    information.streamId(streamId);
                    this.copyRegularHeaders(headers, information);
                } catch (Throwable e) {
                    information.release();
                    throw e;
                }
                context.context(HttpVersion.class, HttpVersion.HTTP_2_0);
                context.context(HttpScope.class, HttpScope.STREAM);
                this.offerReceived(context, state, dst, information);
                return;
            }

            if (stream.isInitialHeadersEmitted()) {
                if (stream.areReceivedTrailersForbidden()) {
                    throw new HttpProtocolStreamException(streamId, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: trailers are prohibited for this response");
                }
                if (!endStream) {
                    throw new HttpProtocolStreamException(streamId, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: trailers must end the stream");
                }
            } else {
                stream.beginInboundMessage(fields, this.serverMode);
            }
            stream.receiveContent(0, endStream);
            if (endStream) {
                stream.markRemoteHalfClosed();
            }
            if (fields.mergeCookies) {
                HttpHeaderUtils.combineCookieFields(headers);
            }
            if (stream.isInitialHeadersEmitted()) {
                TrailerHttpHeaders trailers = (TrailerHttpHeaders) headers;
                headers = null;
                emitTrailerHeaders(context, state, dst, streamId, trailers, endStream);
            } else {
                LastHttpHeaders initial = (LastHttpHeaders) headers;
                headers = null;
                emitInitialHeaders(context, state, dst, streamId, initial, fields, endStream);
                stream.setInitialHeadersEmitted(true);
            }
        } finally {
            if (headers != null) {
                headers.release();
            }
        }
    }

    private void drainReceived(ProtoContext context, Http2DecoderContent state, ProtoSndQueue<HttpObject> dst) {
        while (dst.hasSlot()) {
            HttpObject message = state.pollReceived();
            if (message == null) {
                return;
            }

            dst.offerMessage(message);
            this.recordPublished(context, state, dst, message);
        }
    }

    void offerReceived(ProtoContext context, Http2DecoderContent state, ProtoSndQueue<HttpObject> dst, HttpObject message) {
        if (state.offerReceived(dst, message)) {
            this.recordPublished(context, state, dst, message);
        }
    }

    private void recordPublished(ProtoContext context, Http2DecoderContent state, ProtoSndQueue<HttpObject> dst, HttpObject message) {
        if (Http2MessageFields.terminal(message)) {
            long streamId = message.streamId();
            this.fireEvent(context, Http2StreamCloseEvent.class, new Http2StreamCloseEvent(streamId, true).remote(true));
            // The event may initialize the default partition before the first stream is routed.
            state.publishStreamEnd(dst, streamId);
        }
    }

    private void emitInitialHeaders(ProtoContext context, Http2DecoderContent state, ProtoSndQueue<HttpObject> dst, long streamId, LastHttpHeaders regularHeaders, Http2MessageFields fields, boolean endStream) {
        HttpObject startLine = null;
        try {
            startLine = state.newStartLine((NetChannel) context.getChannel(), streamId, fields);
            state.setLastEmittedStreamId(streamId);
            if (endStream) {
                state.offerResponseStreamId(streamId);
            }

            regularHeaders.streamId(streamId);
            if (fields.normalizeContentLength) {
                regularHeaders.setHeader(HttpHeaderNames.CONTENT_LENGTH, Long.toString(fields.contentLength));
            }

            if (startLine instanceof HttpRequest) {
                if (fields.authority != null) {
                    regularHeaders.removeHeader(HttpHeaderNames.HOST);
                    regularHeaders.addHeader(HttpHeaderNames.HOST, fields.authority, fields.authoritySensitive);
                }
                if (StringUtils.isNotBlank(fields.protocol)) {
                    regularHeaders.addHeader(HttpHeaderNames.PSEUDO_PROTOCOL, fields.protocol, fields.protocolSensitive);
                }
            }

            context.context(HttpVersion.class, HttpVersion.HTTP_2_0);
            context.context(HttpScope.class, HttpScope.STREAM);
            HttpObject emittedStart = startLine;
            startLine = null;
            this.offerReceived(context, state, dst, emittedStart);
            LastHttpHeaders emittedHeaders = regularHeaders;
            regularHeaders = null;
            this.offerReceived(context, state, dst, emittedHeaders);

            if (endStream) {
                LastHttpContent lastContent = HttpObjectUtils.newLastContent();
                lastContent.streamId(streamId);

                this.offerReceived(context, state, dst, lastContent);
            }
        } finally {
            if (startLine != null) {
                startLine.release();
            }
            if (regularHeaders != null) {
                regularHeaders.release();
            }
        }
    }

    private void emitTrailerHeaders(ProtoContext context, Http2DecoderContent state, ProtoSndQueue<HttpObject> dst, long streamId, TrailerHttpHeaders trailerHeaders, boolean endStream) {
        trailerHeaders.streamId(streamId);
        state.setLastEmittedStreamId(streamId);

        this.offerReceived(context, state, dst, trailerHeaders);
        if (endStream) {
            state.offerResponseStreamId(streamId);

            LastHttpContent lastContent = HttpObjectUtils.newLastContent();
            lastContent.streamId(streamId);

            this.offerReceived(context, state, dst, lastContent);
        }
    }

    private void copyRegularHeaders(HttpHeaders source, HttpHeaders target) {
        source.forEachHeader((name, value, sensitive) -> {
            if (StringUtils.startsWith(name, ":")) {
                return;
            }
            target.addHeader(name, value, sensitive);
        });
        HttpHeaderUtils.combineCookieFields(target);
    }

    //

    private <T> void fireEvent(ProtoContext context, Class<T> eventType, T event) {
        try {
            context.context(Http2DecoderContent.class).publishEvent(context, eventType, event, false);
        } catch (Throwable e) {
            logger.error("Error occurred while publishing HTTP/2 event: " + eventType.getSimpleName(), e);
        }
    }

    private void handleStreamError(ProtoContext context, HttpProtocolException protocolError) {
        long streamId = protocolError.getStreamId();
        Http2DecoderContent state = context.context(Http2DecoderContent.class);
        if (state != null) {
            boolean terminal = this.shouldEmitResetTerminal(state.getStream(streamId));
            state.closeStream(streamId);
            state.removeFromResponseQueue(streamId);
            if (terminal) {
                state.offerReceived(null, this.newResetLastContent(streamId, resolveErrorCode(protocolError.errorCode(), Http2ErrorCode.INTERNAL_ERROR)));
            }
        }

        long errorCode = resolveErrorCode(protocolError.errorCode(), Http2ErrorCode.INTERNAL_ERROR);
        Http2Frame frame = resetStreamFrame(streamId, errorCode);
        this.sendControlFrame(context, frame);
        this.fireEvent(context, Http2ResetEvent.class, new Http2ResetEvent(streamId, errorCode).remote(false));
    }

    private void sendControlFrame(ProtoContext context, Http2Frame frame) {
        Http2EncoderContent encoder = context.context(Http2EncoderContent.class);
        if (encoder != null) {
            encoder.offerControl(context.context(Http2DecoderContent.class), frame);
            context.flush();
        } else {
            if (frame.type() == Http2FrameType.RST_STREAM) {
                context.context(Http2DecoderContent.class).recordSentReset(frame.streamId());
            }
            context.sendEncoded(frame);
        }
    }

    private boolean shouldEmitResetTerminal(Http2Stream stream) {
        return stream != null && stream.isInitialObjectPublished() && !stream.isTerminalObjectPublished();
    }

    private LastHttpContent newResetLastContent(long streamId, long errorCode) {
        LastHttpContent lastContent = HttpObjectUtils.newLastContent();
        lastContent.streamId(streamId);
        lastContent.markBad("HTTP/2 stream reset: " + Http2ErrorCode.name(errorCode));
        return lastContent;
    }

    private static Http2Frame resetStreamFrame(long streamId, long errorCode) {
        byte[] payload = new byte[4];
        write32Bits(payload, 0, errorCode);
        return Http2Frame.rstStream(streamId, payload);
    }

    private static Http2Frame goAwayFrame(long lastStreamId, long errorCode, byte[] debugData) {
        byte[] safeDebugData = debugData == null ? new byte[0] : debugData.clone();
        byte[] payload = new byte[8 + safeDebugData.length];
        Http2Frame.writeWireStreamId(payload, lastStreamId);
        write32Bits(payload, 4, errorCode);
        System.arraycopy(safeDebugData, 0, payload, 8, safeDebugData.length);
        return Http2Frame.goaway(payload);
    }

    private static void write32Bits(byte[] target, int offset, long value) {
        target[offset] = (byte) ((value >> 24) & 0xFF);
        target[offset + 1] = (byte) ((value >> 16) & 0xFF);
        target[offset + 2] = (byte) ((value >> 8) & 0xFF);
        target[offset + 3] = (byte) (value & 0xFF);
    }

    private static long resolveErrorCode(long errorCode, long fallback) {
        return errorCode >= 0 ? errorCode : fallback;
    }
}
