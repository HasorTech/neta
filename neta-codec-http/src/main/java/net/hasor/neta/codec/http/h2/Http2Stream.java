/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.codec.http.HttpMethod;
import net.hasor.neta.codec.http.HttpProtocolStreamException;

/**
 * Represents the accumulated state of an HTTP/2 stream.
 * <p>
 * A single HTTP/2 connection can contain multiple concurrent streams, each identified by a unique stream ID.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-02-20
 */
class Http2Stream {
    private final    long                streamId;
    private          Http2StreamState    state;
    private          boolean             initialHeadersEmitted;
    private          int                 sendWindow            = 65535;
    private          Http2OutboundStream outbound;
    private          int                 receiveWindow         = 65535;
    private          int                 consumedBytes;
    // Guarded by the connection's pending-credit queue.
    private          int                 pendingConsumedBytes;
    private          boolean             creditPending;
    private          boolean             initialObjectPublished;
    private volatile boolean             initialObjectReleased;
    private          boolean             terminalObjectPublished;
    private          String              requestMethod;
    private          long                receivedContentLength;
    private          long                expectedContentLength = -1;
    private          boolean             receivedBodyForbidden;
    private          boolean             receivedTrailersForbidden;
    private          boolean             tunnelEstablished;
    private          boolean             rejectingInitialFields;

    void beginInboundMessage(Http2MessageFields fields, boolean serverMode) {
        boolean success = fields.status >= 200 && fields.status < 300;
        this.tunnelEstablished = !serverMode && this.isRequestMethod(HttpMethod.CONNECT) && success;

        boolean resetContent = fields.status == 205;
        boolean headResponse = !serverMode && this.isRequestMethod(HttpMethod.HEAD);
        if (!this.tunnelEstablished && resetContent && !headResponse && fields.contentLength > 0) {
            throw new HttpProtocolStreamException(this.streamId, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: 205 cannot declare nonempty content");
        }

        this.expectedContentLength = fields.contentLength;
        this.receivedTrailersForbidden = fields.status == 204 || fields.status == 304;
        this.receivedBodyForbidden = !this.tunnelEstablished && (this.receivedTrailersForbidden || resetContent || headResponse);
        if (serverMode) {
            this.requestMethod = fields.method;
        }
    }

    void receiveContent(int length, boolean endStream) {
        boolean unexpectedBody = !this.tunnelEstablished && this.receivedBodyForbidden && length != 0;
        if (unexpectedBody || length > Long.MAX_VALUE - this.receivedContentLength) {
            throw new HttpProtocolStreamException(this.streamId, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: unexpected response content");
        }

        long total = this.receivedContentLength + length;
        boolean checkContentLength = !this.tunnelEstablished && !this.receivedBodyForbidden && this.expectedContentLength >= 0;
        if (checkContentLength && (total > this.expectedContentLength || (endStream && total != this.expectedContentLength))) {
            throw new HttpProtocolStreamException(this.streamId, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: content does not match Content-Length");
        }

        this.receivedContentLength = total;
    }

    boolean isRequestMethod(HttpMethod method) {
        return StringUtils.equals(method.name(), this.requestMethod);
    }

    void recordRequestMethod(String method) {
        this.requestMethod = method;
    }

    boolean isTunnelEstablished() {
        return this.tunnelEstablished;
    }

    void establishTunnel() {
        this.tunnelEstablished = true;
    }

    boolean isReceivedBodyForbidden() {
        return this.receivedBodyForbidden;
    }

    boolean areReceivedTrailersForbidden() {
        return this.receivedTrailersForbidden;
    }

    boolean isRejectingInitialFields() {
        return this.rejectingInitialFields;
    }

    void rejectInitialFields() {
        this.rejectingInitialFields = true;
    }

    boolean isInitialObjectPublished() {
        return this.initialObjectPublished;
    }

    void markInitialObjectPublished() {
        this.initialObjectPublished = true;
    }

    void markInitialObjectReleased() {
        this.initialObjectReleased = true;
    }

    boolean isTerminalObjectPublished() {
        return this.terminalObjectPublished;
    }

    void markTerminalObjectPublished() {
        this.terminalObjectPublished = true;
    }

    boolean isDeliveryFinished() {
        return this.terminalObjectPublished && this.initialObjectReleased;
    }

    void finishUpgradeDelivery() {
        this.initialObjectPublished = true;
        this.initialObjectReleased = true;
        this.terminalObjectPublished = true;
    }

    boolean tryReceiveBytes(int length) {
        if (length > 0 && length > this.receiveWindow) {
            return false;
        }

        this.receiveWindow -= length;
        return true;
    }

    void adjustReceiveWindow(int increment) {
        this.receiveWindow = Math.addExact(this.receiveWindow, increment);
    }

    boolean deferConsumedBytes(int length) {
        this.pendingConsumedBytes = Math.addExact(this.pendingConsumedBytes, length);
        if (this.creditPending) {
            return false;
        }

        this.creditPending = true;
        return true;
    }

    int drainConsumedBytes() {
        int length = this.pendingConsumedBytes;
        this.pendingConsumedBytes = 0;
        this.creditPending = false;
        return length;
    }

    void recordConsumedBytes(int length) {
        this.consumedBytes += length;
    }

    boolean isReceiveCreditDue(int threshold) {
        return this.consumedBytes > 0 && (this.consumedBytes >= threshold || this.receiveWindow <= 0);
    }

    int consumedBytes() {
        return this.consumedBytes;
    }

    void clearConsumedBytes() {
        this.consumedBytes = 0;
    }

    /**
     * Creates a new HTTP/2 stream.
     * @param streamId the stream identifier; client-initiated streams are odd and server-initiated streams are even
     */
    public Http2Stream(long streamId) {
        this.streamId = streamId;
        this.state = Http2StreamState.IDLE;
    }

    Http2Stream(long streamId, int sendWindow, int receiveWindow) {
        this(streamId);
        this.sendWindow = sendWindow;
        this.receiveWindow = receiveWindow;
    }

    /**
     * Returns the stream ID.
     */
    public long streamId() {
        return streamId;
    }

    /**
     * Returns the current stream state.
     */
    public Http2StreamState state() {
        return state;
    }

    int sendWindow() {
        return this.sendWindow;
    }

    void sendWindow(int window) {
        this.sendWindow = window;
    }

    boolean canSendData() {
        return this.state != Http2StreamState.CLOSED && this.state != Http2StreamState.HALF_CLOSED_LOCAL;
    }

    boolean canReceiveData() {
        return this.state == Http2StreamState.OPEN || this.state == Http2StreamState.HALF_CLOSED_LOCAL;
    }

    /** RFC 9113 Section 5.1: the stream reached CLOSED with END_STREAM received, late frames are a connection error. */
    private boolean closedAfterRemoteEnd;
    /** RFC 9113 Section 5.1: CLOSED by a reset, the peer may still send frames in flight for a while. */
    private boolean closedByReset;

    void markRemoteHalfClosed() {
        if (this.state == Http2StreamState.HALF_CLOSED_LOCAL) {
            this.state = Http2StreamState.CLOSED;
            this.closedAfterRemoteEnd = true;
        } else if (this.state != Http2StreamState.CLOSED) {
            this.state = Http2StreamState.HALF_CLOSED_REMOTE;
        }
    }

    boolean isClosedAfterRemoteEnd() {
        return this.closedAfterRemoteEnd;
    }

    boolean isClosedByReset() {
        return this.closedByReset;
    }

    void markClosedByReset() {
        if (this.state != Http2StreamState.CLOSED) {
            this.closedByReset = true;
        }
    }

    boolean markLocalHalfClosed() {
        if (!this.canSendData()) {
            return false;
        }

        this.state = this.state == Http2StreamState.HALF_CLOSED_REMOTE ? Http2StreamState.CLOSED : Http2StreamState.HALF_CLOSED_LOCAL;
        return true;
    }

    void outbound(Http2OutboundStream outbound) {
        this.outbound = outbound;
    }

    boolean hasOutbound() {
        return this.outbound != null;
    }

    /**
     * Sets the current stream state.
     * @param state the new state
     */
    public void state(Http2StreamState state) {
        this.state = state;
    }

    /**
     * Returns whether the initial headers have already been emitted.
     */
    public boolean isInitialHeadersEmitted() {
        return this.initialHeadersEmitted;
    }

    /**
     * Sets whether the initial headers have already been emitted.
     * @param initialHeadersEmitted whether they have been emitted
     */
    public void setInitialHeadersEmitted(boolean initialHeadersEmitted) {
        this.initialHeadersEmitted = initialHeadersEmitted;
    }

    /**
     * Releases resources held by the current stream.
     */
    public void release() {
        Http2OutboundStream pending = this.outbound;
        this.outbound = null;
        this.initialHeadersEmitted = false;
        if (pending != null) {
            pending.release();
        }
    }

    @Override
    public String toString() {
        return "Http2Stream{id=" + streamId + ", state=" + state + "}";
    }
}
