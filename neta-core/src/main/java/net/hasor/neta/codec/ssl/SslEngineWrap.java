/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.ssl;
import java.io.IOException;
import java.nio.ByteBuffer;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLEngineResult.HandshakeStatus;
import javax.net.ssl.SSLException;
import net.hasor.cobble.function.ESupplier;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.internal.natives.openssl.OpenSslEngine;

/**
 * Lightweight wrapper around {@link SSLEngine} used by {@link SslHandle}.
 * <p>The actual engine is created lazily when {@link #beginHandshake()} is
 * called. This delays SSL engine construction until the channel is ready and
 * keeps engine creation logic inside the supplied factory.
 * <p>Once initialised, this wrapper exposes the small subset of engine methods
 * needed by Neta's TLS implementation: handshake state queries, packet and
 * application buffer sizing, delegated-task execution, and the single-buffer
 * {@code wrap}/{@code unwrap} operations used by the current pipeline.
 * <p>This type is not thread-safe and is intended to be driven by the same I/O
 * thread that owns the TLS state machine.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-10-20
 * @see SslHandle
 * @see SSLEngine
 */
class SslEngineWrap {
    private static final Logger                            logger = Logger.getLogger(SslHandle.class);
    private final        long                              channelID;
    private final        ESupplier<SSLEngine, IOException> sslEngineFactory;
    private volatile     SSLEngine                         sslEngine;

    public SslEngineWrap(long channelID, ESupplier<SSLEngine, IOException> factory) {
        this.channelID = channelID;
        this.sslEngineFactory = factory;
    }

    public HandshakeStatus getHandshakeStatus() {
        return this.sslEngine.getHandshakeStatus();
    }

    public int getPacketBufferSize() {
        return this.sslEngine.getSession().getPacketBufferSize();
    }

    public int getApplicationBufferSize() {
        return this.sslEngine.getSession().getApplicationBufferSize();
    }

    public SSLEngine unwrap() {
        return this.sslEngine;
    }

    boolean supportsDatagramRenegotiation() {
        return this.datagramEngine() != null;
    }

    void updateKeys() throws SSLException {
        if (this.sslEngine instanceof OpenSslEngine engine) {
            engine.updateKeys();
        } else {
            // JSSE does not expose the peer's KeyUpdate response to applications.
            throw new UnsupportedOperationException("Explicit TLS key updates require OpenSSL");
        }
    }

    long retransmissionDelayNanos() {
        OpenSslEngine datagram = this.datagramEngine();
        return datagram == null ? -1 : datagram.retransmissionDelayNanos();
    }

    void retransmitDatagramIfDue() throws SSLException {
        OpenSslEngine datagram = this.datagramEngine();
        if (datagram != null && datagram.retransmissionDelayNanos() == 0) {
            datagram.retransmit();
        }
    }

    private OpenSslEngine datagramEngine() {
        return this.sslEngine instanceof OpenSslEngine engine && engine.isDatagram() ? engine : null;
    }

    public boolean isOutboundDone() {
        return this.sslEngine.isOutboundDone();
    }

    public void closeOutbound() {
        this.sslEngine.closeOutbound();
    }

    public void closeInbound() {
        try {
            this.sslEngine.closeInbound();
        } catch (SSLException e) {
            if (logger.isDebugEnabled()) {
                // only log in debug mode as it most likely harmless and latest chrome still trigger this all the time.
                //  See https://github.com/netty/netty/issues/1340
                String msg = e.getMessage();
                if (msg == null || !(msg.contains("possible truncation attack") || msg.contains("closing inbound before receiving peer's close_notify"))) {
                    logger.error(this.channelID + " SSLEngine.closeInbound() raised an exception.", e);
                }
            }
        }
    }

    int readCiphertext(ProtoRcvQueue<ByteBuf> src, ByteBuffer dst) throws SSLException {
        // OpenSSL receives one complete UDP datagram for each unwrap.
        if (this.datagramEngine() != null) {
            if (dst.position() != 0 || !src.hasMore()) {
                return 0;
            }
            ByteBuf packet = src.peekMessage();
            if (packet.readableBytes() > dst.remaining()) {
                throw new SSLException("DTLS datagram exceeds the engine's packet buffer");
            }
            int count = packet.readBuffer(dst);
            src.skipMessage(1);
            return count;
        }

        int total = 0;
        while (src.hasMore()) {
            ByteBuf data = src.peekMessage();
            total += data.readBuffer(dst);
            data.markReader();
            if (data.readableBytes() > 0) {
                break;
            } else {
                src.skipMessage(1);
            }
        }

        return total;
    }

    public SSLEngineResult unwrap(ByteBuffer inNetData, ByteBuffer inAppData) throws SSLException {
        return this.sslEngine.unwrap(inNetData, inAppData);
    }

    public SSLEngineResult wrap(ByteBuffer outAppData, ByteBuffer outNetData) throws SSLException {
        return this.sslEngine.wrap(outAppData, outNetData);
    }

    public void beginHandshake() throws IOException {
        this.releaseEngine();

        try {
            this.sslEngine = this.sslEngineFactory.eGet();
            this.sslEngine.beginHandshake();
        } catch (SSLException e) {
            throw e;
        } catch (IOException | RuntimeException e) {
            // Configuration failures must enter the same terminal cleanup as handshake failures.
            throw new SSLException("Unable to initialize TLS engine", e);
        }
    }

    void releaseEngine() {
        SSLEngine engine = this.sslEngine;
        if (engine == null) {
            return;
        }

        try {
            this.closeOutbound();
        } finally {
            try {
                this.closeInbound();
            } finally {
                this.sslEngine = null;
                if (engine instanceof AutoCloseable closeable) {
                    try {
                        closeable.close();
                    } catch (Exception failure) {
                        logger.error("SSL engine cleanup failed for channel " + this.channelID, failure);
                    }
                }
            }
        }
    }

    public Runnable getTask() {
        return () -> {
            if (this.sslEngine == null) {
                return;
            }

            Runnable runnable;
            while ((runnable = this.sslEngine.getDelegatedTask()) != null) {
                runnable.run();
            }
        };
    }
}
