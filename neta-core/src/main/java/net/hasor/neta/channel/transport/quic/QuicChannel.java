/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.SocketTimeoutException;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.concurrent.future.Futures;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SimpleTask;
import net.hasor.neta.channel.transport.quic.tls.QuicTlsEngine;
import net.hasor.neta.channel.transport.udp.UdpChannel;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslHandshakeEvent;
import net.hasor.neta.codec.ssl.SslHandshakePhaseEnum;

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

    void publishHandshakeComplete() {
        if (this.sslContext != null && !this.isClose()) {
            this.fireEvent(SslHandshakeEvent.class, new SslHandshakeEvent(this.sslContext, SslHandshakePhaseEnum.COMPLETE, true));
        }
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
     * Switches the next outgoing 1-RTT packet to new packet protection keys. The caller can
     * send stream data or a PING to drive the exchange. This method does not wait for an ACK.
     * @return true if the keys changed, or false if the handshake, ACK, or key retention rules
     *         do not currently permit an update
     * @throws UnsupportedOperationException if the connection is unencrypted
     * @throws IllegalStateException if the connection is closing
     * @throws IOException if derivation of the next keys fails
     */
    public boolean requestKeyUpdate() throws IOException {
        return this.asyncChannel().requestKeyUpdate();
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

    /** Opens a bidirectional stream within the configured stream connection timeout. */
    public QuicStreamChannel newBidiStreamSync() throws IOException {
        return this.openStreamSync(this::newBidiStreamAsync);
    }

    /** Returns a future for the new bidirectional stream. Its initializer runs on the calling thread. */
    public Future<QuicStreamChannel> newBidiStreamAsync() {
        if (this.quicSoConfig.isMessageMuxMode()) {
            return Futures.buildFailed(new IllegalStateException("Stream channels are disabled in QUIC message mux mode."));
        } else {
            return this.asyncChannel().newStreamChannel(allocateBidiStreamId());
        }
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

    /**
     * Configures the default pipeline for this connection's new stream channels.
     * Set it on connection activation, before opening streams. A null value restores
     * the initializer supplied when binding or connecting. DATAGRAM channels are unaffected.
     */
    public void setStreamInitializer(ProtoInitializer initializer) {
        this.asyncChannel().setStreamInitializer(initializer);
    }

    // ── Uni Stream ────────────────────────────────────────────────

    /**
     * Returns the maximum number of unidirectional streams the peer allows this endpoint to open.
     */
    public long getUniMaxStreams() {
        return this.asyncChannel().getPeerMaxStreamsUni();
    }

    /** Opens a unidirectional stream within the configured stream connection timeout. */
    public QuicStreamChannel newUniStreamSync() throws IOException {
        return this.openStreamSync(this::newUniStreamAsync);
    }

    /** Returns a future for the new unidirectional stream. Its initializer runs on the calling thread. */
    public Future<QuicStreamChannel> newUniStreamAsync() {
        return this.newUniStreamAsync(null);
    }

    /**
     * Opens a unidirectional stream with a pipeline initializer specific to that stream.
     * A null initializer uses the connection's default stream initializer.
     */
    public Future<QuicStreamChannel> newUniStreamAsync(ProtoInitializer initializer) {
        if (this.quicSoConfig.isMessageMuxMode()) {
            return Futures.buildFailed(new IllegalStateException("Stream channels are disabled in QUIC message mux mode."));
        } else {
            return this.asyncChannel().newStreamChannel(allocateUniStreamId(), initializer);
        }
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

    private QuicStreamChannel openStreamSync(Supplier<Future<QuicStreamChannel>> open) throws IOException {
        int timeoutMs = this.quicSoConfig.getStreamConnectionTimeoutMs();
        BasicFuture<QuicStreamChannel> result = new BasicFuture<>();
        this.asyncChannel().getContext().submitSoTask(new SimpleTask(() -> {
            if (result.isDone()) {
                return;
            }

            open.get().onFinal(o -> {
                QuicStreamChannel stream = o.getResult();
                if (stream == null) {
                    Throwable failure = o.getCause();
                    result.failed(failure != null ? failure : new IOException("QUIC stream opening cancelled"));
                } else if (!result.completed(stream)) {
                    stream.closeNow();
                }
            });
        }), null).onFailed(t -> {
            result.failed(t.getCause());
        }).onCancel(t -> {
            result.failed(new IOException("QUIC stream opening task cancelled"));
        });

        try {
            return result.get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (TimeoutException failure) {
            discardStreamOpen(result);
            SocketTimeoutException timeout = new SocketTimeoutException("QUIC stream opening timed out after " + timeoutMs + " ms");
            timeout.initCause(failure);
            throw timeout;
        } catch (InterruptedException failure) {
            discardStreamOpen(result);
            Thread.currentThread().interrupt();
            InterruptedIOException interrupted = new InterruptedIOException("Interrupted while opening a QUIC stream");
            interrupted.initCause(failure);
            throw interrupted;
        } catch (ExecutionException failure) {
            Throwable cause = failure.getCause();
            if (cause instanceof IOException ioFailure) {
                throw ioFailure;
            }
            throw new IOException(cause);
        }
    }

    private static void discardStreamOpen(BasicFuture<QuicStreamChannel> result) {
        if (!result.cancel(false)) {
            result.onCompleted(opened -> opened.getResult().closeNow());
        }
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
