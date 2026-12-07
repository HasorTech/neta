/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.io.IOException;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.channel.transport.quic.tls.QuicTlsEngine;
import net.hasor.neta.channel.transport.udp.UdpChannel;
import net.hasor.neta.codec.ssl.SslContext;

/**
 * Post-handshake QUIC connection channel exposed to the application layer.
 * <p>This object is created only after {@link QuicAsyncChannelHandshake} completes connection establishment and
 * provides public APIs for stream creation, DATAGRAM access, connection-level flow-control adjustment, path probing,
 * and graceful or error-based shutdown.
 * <p><b>Its position inside the internal protocol stack is as follows:</b>
 * <pre>
 *   UDP socket
 *     v
 *   QuicChannelAsync   -- packet, ACK, loss, path, and CID management
 *     +-- QuicChannel           -- public connection handle
 *        +-- QuicStreamChannel*    (multiplexed reliable streams)
 *        +-- QuicDatagramChannel?  (optional RFC 9221 unreliable datagrams)
 * </pre>
 * <p>This channel does not parse packets directly; all packet processing remains the responsibility of
 * {@link QuicChannelAsync}.
 * @author 赵永春 (zyc@hasor.net)
 */
public class QuicChannel extends UdpChannel {
    private final QuicSoConfig   quicSoConfig;
    private final AtomicLong     localMaxStreamsBidi;// max bidi streams we allow peer to open
    private final AtomicLong     localMaxStreamsUni; // max uni streams we allow peer to open
    private final QuicSslContext sslContext;         // SSL context from completed handshake

    /**
     * Creates a QuicChannel from a completed handshake result and reads negotiated outputs from the given QuicChannelAsync.
     */
    QuicChannel(QuicChannelAsync connCh) throws Throwable {
        this(connCh, new QuicPipelineInitialization());
    }

    private QuicChannel(QuicChannelAsync connCh, QuicPipelineInitialization pipeline) throws Throwable {
        super(connCh.getChannelId(), new QuicMonitor(connCh), connCh.getForListen(), pipeline, connCh, connCh.getContext());
        this.quicSoConfig = connCh.getSoConfig();
        boolean clientMode = connCh.isClientMode();
        this.localMaxStreamsBidi = new AtomicLong(connCh.localParameters.getBidiStreams());
        this.localMaxStreamsUni = new AtomicLong(connCh.localParameters.getUniStreams());

        QuicAsyncChannelHandshake handshake = connCh.getHandshake();
        QuicTlsEngine tlsEngine = handshake != null ? handshake.getTlsEngine() : null;
        this.sslContext = tlsEngine == null ? null : new QuicSslContext(this, handshake.sslConfig(), clientMode, connCh.getRemoteAddress(), tlsEngine);

        pipeline.configure(connCh.getInitializer(), this.sslContext);
        connCh.setQuicChannel(this);
    }

    boolean receiveAdmissionClosed() {
        return this.isInputAdmissionClosed();
    }

    @Override
    protected void checkPendingRead() {
        this.asyncChannel().resumePendingReads();
    }

    protected QuicChannelAsync asyncChannel() {
        return (QuicChannelAsync) this.asyncChannel;
    }

    /**
     * Returns the {@link SslContext} associated with the current QUIC connection; returns {@code null} when SSL is disabled.
     */
    public SslContext getSslContext() {
        return this.sslContext;
    }

    public QuicMonitor getQuicMonitor() {
        return (QuicMonitor) this.getMonitor();
    }

    /**
     * Returns the set of stream IDs that are still open, for protocol-level tracking.
     */
    public Set<Long> getOpenStreams() {
        return this.asyncChannel().getStreamIds();
    }

    /**
     * Returns the configured stream exposure mode for the current QUIC connection.
     */
    public QuicChannelMode getStreamMode() {
        return this.quicSoConfig.getStreamMode();
    }

    /**
     * Returns the local connection receive limit. Window updates and {@link #sendMaxDataSize(long)} can increase it.
     */
    public long getMaxDataSize() {
        return this.asyncChannel().connectionReceiveLimit();
    }

    /**
     * Sends a MAX_DATA frame (RFC 9000 §19.9) to raise the connection-level flow-control limit; the new value must be
     * greater than or equal to the current value.
     */
    public Future<QuicChannel> sendMaxDataSize(long newMaxDataSize) {
        long currentDataSize = this.asyncChannel().connectionReceiveLimit();
        if (newMaxDataSize < currentDataSize) {
            throw new IllegalArgumentException("maxDataSize can only increase: current=" + currentDataSize + ", requested=" + newMaxDataSize);
        }

        BasicFuture<QuicChannel> future = new BasicFuture<>();
        try {
            byte[] frame = QuicFlowControl.buildMaxDataFrame(newMaxDataSize);
            future.onCompleted(f -> {
                this.asyncChannel().updateGlobalMaxDataSize(newMaxDataSize);
            });
            this.asyncChannel().sendControlFrame(frame, future);
        } catch (Throwable e) {
            future.failed(e);
        }
        return future;
    }

    // ── Keep-alive / Probe API ─────────────────────────────────────────

    /**
     * Sends a PING frame and returns a future completed with RTT in milliseconds; equivalent to {@code ping(0)},
     * meaning no timeout is set.
     */
    public Future<Long> ping() {
        return this.asyncChannel().sendPingRtt(0);
    }

    /**
     * Sends a PING frame and returns a future completed with RTT in milliseconds; fails when timeoutMs is exceeded,
     * and 0 means no timeout.
     */
    public Future<Long> ping(long timeoutMs) {
        return this.asyncChannel().sendPingRtt(timeoutMs);
    }

    /**
     * Actively starts connection migration to a new network path (RFC 9000 §9) and returns a future containing the
     * measured path RTT.
     */
    public Future<Long> migrate() throws IOException {
        return this.asyncChannel().migrate();
    }

    /** Sends a PATH_CHALLENGE with a fresh unpredictable value; the peer should return a matching PATH_RESPONSE. */
    public Future<QuicChannel> pathChallenge() {
        BasicFuture<QuicChannel> future = new BasicFuture<>();
        try {
            byte[] frame = QuicPathValidator.buildPathChallengeFrame(QuicPathValidator.randomChallengeData());
            this.asyncChannel().sendControlFrame(frame, future);
        } catch (Throwable e) {
            future.failed(e);
        }
        return future;
    }

    // ── Connection lifecycle ───────────────────────────────────────────

    /**
     * Sends a CONNECTION_CLOSE frame with the given error code and reason, then closes the connection; see
     * {@link QuicErrorCode} for error-code meanings.
     */
    public Future<QuicChannel> closeWithError(long errorCode, String reason) {
        BasicFuture<QuicChannel> future = new BasicFuture<>();
        this.asyncChannel().closeWithError(errorCode, reason, future);
        return future;
    }

    /**
     * Closes the connection with the application protocol's 62-bit error code.
     * The optional UTF-8 reason is bounded to fit a single close packet.
     */
    public Future<QuicChannel> closeWithApplicationError(long code, String reason) {
        BasicFuture<QuicChannel> future = new BasicFuture<>();
        this.asyncChannel().closeWithApplicationError(code, reason, future);
        return future;
    }

    /**
     * Gracefully closes the current QUIC connection by sending a CONNECTION_CLOSE frame carrying
     * {@link QuicErrorCode#NO_ERROR}.
     */
    public Future<QuicChannel> closeGracefully() {
        return closeWithError(QuicErrorCode.NO_ERROR, "");
    }

    /**
     * Sends a RESET_STREAM frame for the specified stream ID.
     */
    public Future<QuicChannel> sendReset(long streamId, long errorCode, long finalSize) {
        BasicFuture<QuicChannel> future = new BasicFuture<>();
        try {
            this.asyncChannel().prepareStreamControl(streamId, QuicFrameType.RESET_STREAM);
            this.asyncChannel().resetStreamSend(streamId, errorCode, finalSize, future);
        } catch (Throwable e) {
            future.failed(e);
        }
        return future;
    }

    /**
     * Sends a STOP_SENDING frame for the specified stream ID.
     */
    public Future<QuicChannel> sendStop(long streamId, long errorCode) {
        BasicFuture<QuicChannel> future = new BasicFuture<>();
        try {
            this.asyncChannel().prepareStreamControl(streamId, QuicFrameType.STOP_SENDING);
            this.asyncChannel().stopStreamReceive(streamId, errorCode, future);
        } catch (Throwable e) {
            future.failed(e);
        }
        return future;
    }

    /**
     * Returns the open {@link QuicStreamChannel} corresponding to the given stream ID (RFC 9000 §2.1); returns null
     * if none exists.
     */
    public QuicStreamChannel findStream(long streamId) {
        return this.asyncChannel().findStream(streamId);
    }

    // ── Bidi Stream ────────────────────────────────────────────────

    /**
     * Returns the maximum number of bidirectional streams the peer allows this endpoint to open.
     */
    public long getBidiMaxStreams() {
        return this.asyncChannel().getPeerMaxStreamsBidi();
    }

    /**
     * Asynchronously creates a new bidirectional stream, with the stream ID assigned automatically by the framework.
     */
    public Future<QuicStreamChannel> newBidiStream() {
        if (this.quicSoConfig.isMessageMuxMode()) {
            return net.hasor.cobble.concurrent.future.Futures.buildFailed(new IllegalStateException("Stream channels are disabled in QUIC message mux mode."));
        }
        return this.asyncChannel().newStreamChannel(allocateBidiStreamId());
    }

    /**
     * Computes the next bidirectional stream ID.
     */
    public long allocateBidiStreamId() {
        return this.asyncChannel().allocateStreamId(true);
    }

    /**
     * Sends a MAX_STREAMS (bidirectional) frame (RFC 9000 §19.11) and increases the bidirectional stream limit by
     * upgradeIncr.
     */
    public Future<QuicChannel> upgradeBidiStreams(long upgradeIncr) {
        return upgradeStreams(this.localMaxStreamsBidi, QuicFrameType.MAX_STREAMS_BIDI, upgradeIncr);
    }

    // ── Uni Stream ────────────────────────────────────────────────

    /**
     * Returns the maximum number of unidirectional streams the peer allows this endpoint to open.
     */
    public long getUniMaxStreams() {
        return this.asyncChannel().getPeerMaxStreamsUni();
    }

    /**
     * Asynchronously creates a new unidirectional stream, with the stream ID assigned automatically by the framework.
     */
    public Future<QuicStreamChannel> newUniStream() {
        if (this.quicSoConfig.isMessageMuxMode()) {
            return net.hasor.cobble.concurrent.future.Futures.buildFailed(new IllegalStateException("Stream channels are disabled in QUIC message mux mode."));
        }
        return this.asyncChannel().newStreamChannel(allocateUniStreamId());
    }

    /**
     * Computes the next unidirectional stream ID.
     */
    public long allocateUniStreamId() {
        return this.asyncChannel().allocateStreamId(false);
    }

    /**
     * Sends a MAX_STREAMS (unidirectional) frame (RFC 9000 §19.11) and increases the unidirectional stream limit by
     * upgradeIncr.
     */
    public Future<QuicChannel> upgradeUniStreams(long upgradeIncr) {
        return upgradeStreams(this.localMaxStreamsUni, QuicFrameType.MAX_STREAMS_UNI, upgradeIncr);
    }

    private Future<QuicChannel> upgradeStreams(AtomicLong requested, int type, long increment) {
        BasicFuture<QuicChannel> future = new BasicFuture<>();
        try {
            long count = requested.updateAndGet(current -> {
                if (increment < 0 || increment > QuicChannelAsync.MAX_STREAM_COUNT - current) {
                    throw new IllegalArgumentException("Invalid increase to QUIC stream count");
                }
                return current + increment;
            });
            byte[] frame = new byte[1 + QuicVarInt.encodedLength(count)];
            frame[0] = (byte) type;
            QuicVarInt.encodeTo(frame, 1, count);
            this.asyncChannel().sendControlFrame(frame, future);
        } catch (Throwable e) {
            future.failed(e);
        }
        return future;
    }

    // ── DATAGRAM API (RFC 9221) ────────────────────────────────────────

    /**
     * Returns whether the current connection supports sending or receiving DATAGRAM frames.
     */
    public boolean isSupportDatagram() {
        return !this.quicSoConfig.isDisableDatagram() && this.asyncChannel().supportsDatagram();
    }

    /**
     * Returns the maximum complete DATAGRAM frame size the peer accepts, or zero when sending is unsupported.
     */
    public long getDatagramFrameSize() {
        return this.asyncChannel().getPeerDatagramMaxData();
    }

    /**
     * Returns the existing {@link QuicDatagramChannel}; returns null if it has not been opened yet and will not create
     * one automatically.
     */
    public QuicDatagramChannel getDatagramChannel() {
        return this.asyncChannel().onlyGetDatagramChannel();
    }

    /**
     * Asynchronously opens the DATAGRAM channel for the current connection, returning the existing one if it is already
     * present; throws when DATAGRAM is disabled or unsupported.
     */
    public Future<QuicDatagramChannel> openDatagramChannel() throws IOException {
        if (this.quicSoConfig.isDisableDatagram()) {
            throw new IllegalStateException("DATAGRAM is administratively disabled by QuicSoConfig.disableDatagram=true");
        }
        if (!isSupportDatagram()) {
            throw new IllegalStateException("DATAGRAM not supported: negotiated datagramFrameSize=0");
        }

        return this.asyncChannel().getOrCreateDatagramChannel();
    }
}
