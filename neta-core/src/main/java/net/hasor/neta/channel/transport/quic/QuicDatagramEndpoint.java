/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.concurrent.future.Futures;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SimpleTask;
import net.hasor.neta.channel.SoCloseException;
import net.hasor.neta.channel.SoContextService;

/** Owns DATAGRAM negotiation limits, channel initialization and receive delivery. */
final class QuicDatagramEndpoint {
    private static final Logger logger                 = Logger.getLogger(QuicDatagramEndpoint.class);
    private static final int    MAX_PENDING_DELIVERIES = 64;

    private final    Object                           connectionLock;
    private final    AtomicBoolean                    closed;
    private final    SoContextService                 context;
    private final    ProtoInitializer                 initializer;
    private final    QuicSoConfig                     quicSoConfig;
    private final    long                             localFrameLimit;
    private final    long                             peerFrameLimit;
    private volatile QuicDatagramChannel              datagramChannel;
    private          BasicFuture<QuicDatagramChannel> datagramCreation;
    private          Thread                           datagramCreationThread;
    private          List<PendingDatagram>            pendingDatagramDeliveries;

    QuicDatagramEndpoint(Object connectionLock, AtomicBoolean closed, SoContextService context, ProtoInitializer initializer, QuicSoConfig quicSoConfig, long localFrameLimit, long peerFrameLimit) {
        this.connectionLock = connectionLock;
        this.closed = closed;
        this.context = context;
        this.initializer = initializer;
        this.quicSoConfig = quicSoConfig;
        this.localFrameLimit = localFrameLimit;
        this.peerFrameLimit = peerFrameLimit;
    }

    boolean isNegotiated() {
        return this.localFrameLimit > 0 || this.peerFrameLimit > 0;
    }

    long getPeerFrameLimit() {
        return this.peerFrameLimit;
    }

    QuicDatagramChannel getChannel() {
        return this.datagramChannel;
    }

    QuicDatagramChannel detachChannel() {
        QuicDatagramChannel channel = this.datagramChannel;
        this.datagramChannel = null;
        return channel;
    }

    BasicFuture<QuicDatagramChannel> detachCreation() {
        synchronized (this.connectionLock) {
            BasicFuture<QuicDatagramChannel> creation = this.datagramCreation;
            this.pendingDatagramDeliveries = null;
            this.datagramCreation = null;
            this.datagramCreationThread = null;
            return creation;
        }
    }

    Future<QuicDatagramChannel> open(QuicChannel parent) {
        BasicFuture<QuicDatagramChannel> future;
        synchronized (this.connectionLock) {
            if (this.closed.get()) {
                return Futures.buildFailed(new SoCloseException("Channel is closed"));
            }
            if (this.datagramChannel != null) {
                return Futures.buildCompleted(this.datagramChannel);
            }
            if (this.datagramCreation != null) {
                if (this.datagramCreationThread == Thread.currentThread()) {
                    return Futures.buildFailed(new IllegalStateException("DATAGRAM channel initialization is already in progress on this thread"));
                }
                return this.datagramCreation;
            }
            if (this.quicSoConfig.isDisableDatagram()) {
                return Futures.buildFailed(new IllegalStateException("DATAGRAM channel is disabled by local configuration"));
            }
            if (!isNegotiated()) {
                return Futures.buildFailed(new IllegalStateException("DATAGRAM frames not supported: neither endpoint advertised max_datagram_frame_size"));
            }
            if (parent == null) {
                return Futures.buildFailed(new IllegalStateException("QuicChannel not yet created; handshake may not be complete"));
            }
            future = new BasicFuture<>();
            this.datagramCreation = future;
            this.datagramCreationThread = Thread.currentThread();
        }

        QuicDatagramChannel datagram = null;
        try {
            long channelId = this.context.nextID();
            QuicDatagramChannelAsync async = new QuicDatagramChannelAsync(channelId, parent, this.context);
            datagram = new QuicDatagramChannel(parent, async, this.initializer);
            if (datagram.isClose()) {
                throw new SoCloseException("DATAGRAM channel closed during initialization");
            }
            this.context.initChannel(datagram, true);
            List<PendingDatagram> pending;
            synchronized (this.connectionLock) {
                if (datagram.isClose() || this.closed.get()) {
                    throw new SoCloseException("Channel closed while creating DATAGRAM channel");
                }
                this.datagramChannel = datagram;
                pending = this.pendingDatagramDeliveries;
                detachCreation();
            }
            if (pending != null) {
                submitPendingDatagrams(datagram, pending);
            }
            try {
                future.completed(datagram);
            } catch (Throwable callbackFailure) {
                logger.error("QUIC DATAGRAM initialization listener threw", callbackFailure);
            }
        } catch (Throwable error) {
            detachCreation();
            if (datagram != null) {
                try {
                    datagram.closeNow();
                } catch (Throwable closeFailure) {
                    if (closeFailure != error) {
                        error.addSuppressed(closeFailure);
                    }
                }
            }
            try {
                future.failed(error);
            } catch (Throwable callbackFailure) {
                logger.error("QUIC DATAGRAM initialization failure listener threw", callbackFailure);
            }
        }
        return future;
    }

    private void submitPendingDatagrams(QuicDatagramChannel channel, List<PendingDatagram> pending) {
        try {
            this.context.submitSoTask(new SimpleTask(() -> {
                for (PendingDatagram packet : pending) {
                    if (channel.isClose() || this.closed.get()) {
                        break;
                    }
                    deliverDatagram(channel, packet.payload, 0, packet.payload.length, packet.early);
                }
            }), null);
        } catch (RuntimeException failure) {
            logger.warn("Cannot schedule pending QUIC DATAGRAM deliveries", failure);
        }
    }

    /** Applies the receive limit to the complete DATAGRAM frame as required by RFC 9221 §5. */
    int receive(QuicChannel parent, byte[] data, int pos, int frameType, int frameStart, boolean early) throws QuicException {
        int dataLength;
        if (QuicFrameType.datagramHasLen(frameType)) {
            long[] length;
            try {
                length = QuicVarInt.decode(data, pos);
            } catch (IllegalArgumentException e) {
                throw new QuicException(QuicErrorCode.FRAME_ENCODING_ERROR, "Incomplete DATAGRAM length");
            }
            pos += (int) length[1];
            if (length[0] > data.length - pos) {
                throw new QuicException(QuicErrorCode.FRAME_ENCODING_ERROR, "Incomplete DATAGRAM payload");
            }
            dataLength = (int) length[0];
        } else {
            dataLength = data.length - pos;
        }

        if (pos - frameStart + dataLength > this.localFrameLimit) {
            throw new QuicException(QuicErrorCode.PROTOCOL_VIOLATION, "DATAGRAM exceeds advertised max_datagram_frame_size");
        }

        // ── Administratively disabled — silently discard ────────────────
        if (this.quicSoConfig.isDisableDatagram()) {
            logger.warn("Received DATAGRAM frame but datagram is administratively disabled, discarding");
            return pos + dataLength;
        }

        // DATAGRAM may arrive while another thread is initializing its channel.
        QuicDatagramChannel channel = this.datagramChannel;
        if (channel == null) {
            Future<QuicDatagramChannel> creation = open(parent);
            synchronized (this.connectionLock) {
                if (creation == this.datagramCreation) {
                    if (this.pendingDatagramDeliveries == null) {
                        this.pendingDatagramDeliveries = new ArrayList<>();
                    }
                    if (this.pendingDatagramDeliveries.size() < MAX_PENDING_DELIVERIES) {
                        this.pendingDatagramDeliveries.add(new PendingDatagram(Arrays.copyOfRange(data, pos, pos + dataLength), early));
                    }
                    return pos + dataLength;
                }
                channel = this.datagramChannel;
            }
            if (channel == null) {
                logger.warn("Cannot deliver DATAGRAM: datagram channel creation failed");
                return pos + dataLength;
            }
        }

        deliverDatagram(channel, data, pos, dataLength, early);
        return pos + dataLength;
    }

    private void deliverDatagram(QuicDatagramChannel channel, byte[] data, int offset, int length, boolean early) {
        ByteBuf buffer = ByteBufUtils.DEFAULT_ALLOCATOR.buffer(length);
        if (length > 0) {
            buffer.writeBytes(data, offset, length);
            buffer.markWriter();
        }
        this.context.notifyRcvChannelData(channel.getChannelId(), new QuicDatagramMessage(buffer, early));
    }

    private record PendingDatagram(byte[] payload, boolean early) {
    }
}
