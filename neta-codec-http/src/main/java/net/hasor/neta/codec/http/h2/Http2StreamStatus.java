/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.util.Objects;

/**
 * A tracked stream's wire state and CONNECT progress.
 * The wire state can be CLOSED while the codec still owns input or output for the stream.
 * The decoder may have retired a stream still tracked by the encoder.
 */
public final class Http2StreamStatus {
    private final long             streamId;
    private final Http2StreamState state;
    private final boolean          decoderTracked;
    private final boolean          tunnelEstablished;
    private final boolean          connectResponsePending;

    Http2StreamStatus(long streamId, Http2StreamState state, boolean decoderTracked, boolean tunnelEstablished, boolean connectResponsePending) {
        this.streamId = streamId;
        this.state = state;
        this.decoderTracked = decoderTracked;
        this.tunnelEstablished = tunnelEstablished;
        this.connectResponsePending = connectResponsePending;
    }

    public long getStreamId() {
        return this.streamId;
    }

    public Http2StreamState getState() {
        return this.state;
    }

    public boolean isDecoderTracked() {
        return this.decoderTracked;
    }

    public boolean isTunnelEstablished() {
        return this.tunnelEstablished;
    }

    public boolean isConnectResponsePending() {
        return this.connectResponsePending;
    }

    @Override
    public boolean equals(Object obj) {
        return obj instanceof Http2StreamStatus other && this.streamId == other.streamId && Objects.equals(this.state, other.state) && this.decoderTracked == other.decoderTracked && this.tunnelEstablished == other.tunnelEstablished && this.connectResponsePending == other.connectResponsePending;
    }

    @Override
    public int hashCode() {
        int hash = Long.hashCode(this.streamId);
        hash = 31 * hash + Objects.hashCode(this.state);
        hash = 31 * hash + Boolean.hashCode(this.decoderTracked);
        hash = 31 * hash + Boolean.hashCode(this.tunnelEstablished);
        hash = 31 * hash + Boolean.hashCode(this.connectResponsePending);
        return hash;
    }

    @Override
    public String toString() {
        return "Http2StreamStatus[streamId=" + this.streamId + ", state=" + this.state + ", decoderTracked=" + this.decoderTracked + ", tunnelEstablished=" + this.tunnelEstablished + ", connectResponsePending=" + this.connectResponsePending + "]";
    }
}
