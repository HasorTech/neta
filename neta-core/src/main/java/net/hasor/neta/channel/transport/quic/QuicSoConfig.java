/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.net.SocketAddress;
import java.util.function.BiConsumer;
import java.util.function.LongSupplier;
import net.hasor.neta.channel.transport.udp.UdpSoConfig;
import net.hasor.neta.codec.ssl.SslCertConfig;

/**
 * QUIC-specific channel configuration built on top of {@link UdpSoConfig}.
 * <p>This object carries two categories of settings:
 * <ul>
 *   <li>transport parameters advertised to the peer during the QUIC handshake, such as {@code initial_max_data},
 *       {@code initial_max_streams_*}, and DATAGRAM limits</li>
 *   <li>settings that only affect local runtime policy, such as certificate configuration, stream idle timeout,
 *       DATAGRAM enablement, and version selection</li>
 * </ul>
 * <p>Not every field becomes a negotiated wire-level parameter; some options only affect local behavior after the
 * connection is established.
 * @author 赵永春 (zyc@hasor.net)
 */
public class QuicSoConfig extends UdpSoConfig {
    // ── SSL configuration ─────────────────────────────────────────────
    private          SslCertConfig    sslConfig;                                   // TLS certificate and private-key configuration; null means TLS is disabled
    private volatile QuicTicketPolicy ticketPolicy;
    BiConsumer<SocketAddress, String> handshakeTrace;
    LongSupplier                      ticketClock = System::nanoTime;
    // ── Connection-level configuration ────────────────────────────────
    private          int             connectionIdLength               = 8;        // Connection ID length in bytes, range 0-20 (RFC 9000 §17.2)
    private volatile int             streamConnectionTimeoutMs        = 10_000;
    // ── Transport parameters (RFC 9000 §18.2) ────────────────────────
    private          long            tpMaxIdleTimeout                 = 30000;    // Connection idle timeout in milliseconds; 0 means disabled
    private          long            streamIdleTimeoutMs              = 0;        // Stream idle timeout in milliseconds; 0 means disabled (application policy, not a transport parameter)
    private          long            tpInitialFrameMaxData            = 1048576;  // Initial connection-level receive window, mapped to initial_max_data
    private          long            tpInitialMaxStreamDataBidiLocal  = 262144;   // Initial receive window for locally initiated bidirectional streams
    private          long            tpInitialMaxStreamDataBidiRemote = 262144;   // Initial receive window for peer-initiated bidirectional streams
    private          long            tpInitialMaxStreamDataUni        = 262144;   // Initial receive window for peer-initiated unidirectional streams
    private          long            tpInitialMaxStreamsBidi          = 100;      // Maximum number of bidirectional streams the peer may open cumulatively
    private          long            tpInitialMaxStreamsUni           = 100;      // Maximum number of unidirectional streams the peer may open cumulatively
    private          long            tpInitialDatagramFrameMaxData    = 0;        // Maximum complete inbound DATAGRAM frame size; 0 disables reception (RFC 9221)
    private          boolean         disableDatagram                  = false;
    private          QuicChannelMode streamMode                       = QuicChannelMode.STREAM;
    private          QuicVersion     quicVersion                      = QuicVersion.V1;
    private volatile QuicEarlyData   earlyData;

    public QuicEarlyData getEarlyData() {
        return this.earlyData;
    }

    /** Configures one replayable client write per connection. Null disables early sending. */
    public QuicSoConfig setEarlyData(QuicEarlyData earlyData) {
        this.earlyData = earlyData;
        return this;
    }

    public QuicSoConfig() {
        super(QuicProvider.NAME);
        this.setRcvPacketSize(65535);
    }

    // ── SSL configuration ─────────────────────────────────────────────

    /**
     * Returns whether standard TLS-protected QUIC is enabled.
     * Without SSL configuration, this transport uses Neta's private plaintext mode,
     * not RFC QUIC; it provides no TLS authentication or confidentiality.
     */
    public boolean isSslEnabled() {
        return this.sslConfig != null;
    }

    /**
     * Returns the shared SSL certificate configuration.
     */
    public SslCertConfig getSslConfig() {
        return this.sslConfig;
    }

    /**
     * Sets the shared SSL certificate configuration.
     */
    public void setSslConfig(SslCertConfig sslConfig) {
        this.sslConfig = sslConfig;
    }

    /** Ticket policy. Servers require an explicit policy at bind time. Clients can optionally configure one. */
    public QuicTicketPolicy getTicketPolicy() {
        return this.ticketPolicy;
    }

    public QuicSoConfig setTicketPolicy(QuicTicketPolicy policy) {
        this.ticketPolicy = java.util.Objects.requireNonNull(policy, "ticketPolicy");
        return this;
    }

    // ── Connection-level configuration ────────────────────────────────

    /**
     * Returns the generated QUIC Connection ID length in bytes.
     */
    public int getConnectionIdLength() {
        return this.connectionIdLength;
    }

    /**
     * Sets the generated QUIC Connection ID length.
     * @param connectionIdLength valid lengths range from 0 to 20
     */
    public QuicSoConfig setConnectionIdLength(int connectionIdLength) {
        if (connectionIdLength < 0 || connectionIdLength > 20) {
            throw new IllegalArgumentException("connectionIdLength must be 0-20 per RFC 9000 §17.2: " + connectionIdLength);
        }

        this.connectionIdLength = connectionIdLength;
        return this;
    }

    // ── Transport parameters (RFC 9000 §18.2) ────────────────────────

    /**
     * Returns the connection idle timeout in milliseconds.
     */
    public long getTpMaxIdleTimeout() {
        return this.tpMaxIdleTimeout;
    }

    /**
     * Sets the connection idle timeout in milliseconds.
     */
    public QuicSoConfig setTpMaxIdleTimeout(long value) {
        QuicVarInt.encodedLength(value);
        this.tpMaxIdleTimeout = value;
        return this;
    }

    /**
     * Returns the initial connection-level receive window, mapped to initial_max_data.
     */
    public long getTpInitialFrameMaxData() {
        return this.tpInitialFrameMaxData;
    }

    /**
     * Sets the initial connection-level receive window, mapped to initial_max_data.
     */
    public QuicSoConfig setTpInitialFrameMaxData(long value) {
        QuicVarInt.encodedLength(value);
        this.tpInitialFrameMaxData = value;
        return this;
    }

    /**
     * Returns the initial receive window for locally initiated bidirectional streams.
     */
    public long getTpInitialMaxStreamDataBidiLocal() {
        return this.tpInitialMaxStreamDataBidiLocal;
    }

    /**
     * Sets the initial receive window for locally initiated bidirectional streams.
     */
    public QuicSoConfig setTpInitialMaxStreamDataBidiLocal(long value) {
        QuicVarInt.encodedLength(value);
        this.tpInitialMaxStreamDataBidiLocal = value;
        return this;
    }

    /**
     * Returns the initial receive window for peer-initiated bidirectional streams.
     */
    public long getTpInitialMaxStreamDataBidiRemote() {
        return this.tpInitialMaxStreamDataBidiRemote;
    }

    /**
     * Sets the initial receive window for peer-initiated bidirectional streams.
     */
    public QuicSoConfig setTpInitialMaxStreamDataBidiRemote(long value) {
        QuicVarInt.encodedLength(value);
        this.tpInitialMaxStreamDataBidiRemote = value;
        return this;
    }

    /**
     * Returns the initial receive window for peer-initiated unidirectional streams.
     */
    public long getTpInitialMaxStreamDataUni() {
        return this.tpInitialMaxStreamDataUni;
    }

    /**
     * Sets the initial receive window for peer-initiated unidirectional streams.
     */
    public QuicSoConfig setTpInitialMaxStreamDataUni(long value) {
        QuicVarInt.encodedLength(value);
        this.tpInitialMaxStreamDataUni = value;
        return this;
    }

    /**
     * Returns the maximum number of bidirectional streams the peer may open cumulatively.
     */
    public long getTpInitialMaxStreamsBidi() {
        return this.tpInitialMaxStreamsBidi;
    }

    /**
     * Sets the maximum number of bidirectional streams the peer may open cumulatively.
     */
    public QuicSoConfig setTpInitialMaxStreamsBidi(long value) {
        if (value < 0 || value > QuicChannelAsync.MAX_STREAM_COUNT) {
            throw new IllegalArgumentException("QUIC initial stream count is outside the 60-bit count range");
        }
        this.tpInitialMaxStreamsBidi = value;
        return this;
    }

    /**
     * Returns the maximum number of unidirectional streams the peer may open cumulatively.
     */
    public long getTpInitialMaxStreamsUni() {
        return this.tpInitialMaxStreamsUni;
    }

    /**
     * Sets the maximum number of unidirectional streams the peer may open cumulatively.
     */
    public QuicSoConfig setTpInitialMaxStreamsUni(long value) {
        if (value < 0 || value > QuicChannelAsync.MAX_STREAM_COUNT) {
            throw new IllegalArgumentException("QUIC initial stream count is outside the 60-bit count range");
        }
        this.tpInitialMaxStreamsUni = value;
        return this;
    }

    /**
     * Returns the maximum complete DATAGRAM frame size this endpoint accepts.
     * <p>Zero disables DATAGRAM reception.
     */
    public long getTpInitialDatagramFrameMaxData() {
        return this.tpInitialDatagramFrameMaxData;
    }

    /**
     * Sets the maximum complete DATAGRAM frame size this endpoint accepts.
     * <p>Zero disables DATAGRAM reception.
     */
    public QuicSoConfig setTpInitialDatagramFrameMaxData(long value) {
        QuicVarInt.encodedLength(value);
        this.tpInitialDatagramFrameMaxData = value;
        return this;
    }

    /**
     * Returns whether DATAGRAM is explicitly disabled by administrative policy.
     */
    public boolean isDisableDatagram() {
        return this.disableDatagram;
    }

    /**
     * Sets whether application-level DATAGRAM capability is disabled.
     */
    public QuicSoConfig setDisableDatagram(boolean disableDatagram) {
        this.disableDatagram = disableDatagram;
        return this;
    }

    /**
     * Returns how QUIC stream payload is exposed to the upper pipeline.
     */
    public QuicChannelMode getStreamMode() {
        return this.streamMode;
    }

    /**
     * Sets how QUIC stream payload is exposed to the upper pipeline.
     */
    public QuicSoConfig setStreamMode(QuicChannelMode streamMode) {
        if (streamMode == null) {
            throw new IllegalArgumentException("streamMode must not be null");
        }

        this.streamMode = streamMode;
        return this;
    }

    /**
     * Returns whether the transport uses per-stream child channels.
     */
    public boolean isStreamChannelMode() {
        return this.streamMode == QuicChannelMode.STREAM;
    }

    /**
     * Returns whether the transport delivers reassembled stream payload as {@link QuicMessage} on the connection pipeline.
     */
    public boolean isMessageMuxMode() {
        return this.streamMode == QuicChannelMode.CHANNEL;
    }

    // ── QUIC version ──────────────────────────────────────────────────

    /**
     * Returns the QUIC protocol version used by the current configuration.
     */
    public QuicVersion getQuicVersion() {
        return this.quicVersion;
    }

    /**
     * Sets the QUIC protocol version to use, such as V1 or V2.
     */
    public QuicSoConfig setQuicVersion(QuicVersion quicVersion) {
        if (quicVersion == null) {
            throw new IllegalArgumentException("quicVersion must not be null");
        }

        this.quicVersion = quicVersion;
        return this;
    }

    /** Returns the maximum wait for a synchronous local stream open, in milliseconds. */
    public int getStreamConnectionTimeoutMs() {
        return this.streamConnectionTimeoutMs;
    }

    /** Sets a positive timeout for synchronous local stream creation. */
    public QuicSoConfig setStreamConnectionTimeoutMs(int streamConnectionTimeoutMs) {
        if (streamConnectionTimeoutMs <= 0) {
            throw new IllegalArgumentException("streamConnectionTimeoutMs must be positive: " + streamConnectionTimeoutMs);
        }
        this.streamConnectionTimeoutMs = streamConnectionTimeoutMs;
        return this;
    }

    // ── Stream idle timeout ───────────────────────────────────────────

    /**
     * Returns the stream-level idle timeout in milliseconds.
     * <p>0 means this policy is disabled.
     */
    public long getStreamIdleTimeoutMs() {
        return this.streamIdleTimeoutMs;
    }

    /**
     * Sets the stream-level idle timeout in milliseconds.
     * <p>On encrypted connections the local endpoint resets an idle send direction and asks the peer
     * to stop an idle receive direction. The interval starts when the stream opens and restarts
     * when STREAM data is received or new STREAM bytes are sent. Zero disables the policy.
     */
    public QuicSoConfig setStreamIdleTimeoutMs(long streamIdleTimeoutMs) {
        if (streamIdleTimeoutMs < 0) {
            throw new IllegalArgumentException("streamIdleTimeoutMs must be non-negative: " + streamIdleTimeoutMs);
        }

        this.streamIdleTimeoutMs = streamIdleTimeoutMs;
        return this;
    }
}
