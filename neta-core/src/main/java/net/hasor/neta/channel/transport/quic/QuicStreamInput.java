/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import net.hasor.cobble.io.IOUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.SimpleTask;
import net.hasor.neta.channel.SoInputCloseException;

/** Owns buffered stream input and drains it when the receiving pipeline has capacity. */
final class QuicStreamInput {
    private final QuicChannelAsync                 connection;
    private final Map<Long, QuicStreamReassembler> streamReassemblers = new ConcurrentHashMap<>();
    private final QuicStreamReassembler.PageBudget streamPageBudget   = new QuicStreamReassembler.PageBudget(QuicStreamReassembler.CONNECTION_PAGE_LIMIT);
    private final QuicReceiveBacklog               receiveBacklog     = new QuicReceiveBacklog();

    QuicStreamInput(QuicChannelAsync connection) {
        this.connection = connection;
    }

    QuicStreamReassembler forStream(long streamId) {
        return this.streamReassemblers.computeIfAbsent(streamId, ignored -> new QuicStreamReassembler(this.streamPageBudget));
    }

    QuicStreamReassembler get(long streamId) {
        return this.streamReassemblers.get(streamId);
    }

    int size() {
        return this.streamReassemblers.size();
    }

    int retainedPages() {
        return this.streamPageBudget.used();
    }

    void discard(long streamId) {
        QuicStreamReassembler removed = this.streamReassemblers.remove(streamId);
        if (removed != null) {
            removed.close();
        }
    }

    void unblock(long streamId) {
        this.receiveBacklog.remove(streamId);
    }

    boolean deferBehindBlockedStreams(long streamId) {
        return this.receiveBacklog.deferBehindBlockedStreams(streamId);
    }

    void clear() {
        this.streamReassemblers.values().forEach(QuicStreamReassembler::close);
        this.streamReassemblers.clear();
        this.receiveBacklog.clear();
    }

    void deliver(long streamId, QuicStreamState state, QuicStreamReassembler reassembler, QuicStreamChannel stream) {
        NetChannel target = connection.getSoConfig().isMessageMuxMode() ? connection.applicationChannel() : stream;
        if (target == null) {
            return;
        }
        if (!state.deliveryActive.compareAndSet(false, true)) {
            this.receiveBacklog.block(streamId);
            if (!state.deliveryActive.get()) {
                if (connection.isClosed() || state.receiveFinished || state.receiveStopped || this.streamReassemblers.get(streamId) != reassembler) {
                    this.receiveBacklog.remove(streamId);
                } else if (!target.isReadBackpressured()) {
                    resumePendingReads();
                }
            }
            return;
        }

        boolean stalled = false;
        boolean stopInput = false;
        try {
            boolean sentFinalMessage = false;
            while (true) {
                byte[] contiguous;
                boolean messageFin = false;
                boolean early;
                synchronized (target) {
                    if (target.isClose() || receiveAdmissionClosed(target)) {
                        stopInput = true;
                        break;
                    }
                    if (target.isReadBackpressured()) {
                        this.receiveBacklog.block(streamId);
                        stalled = true;
                        break;
                    }
                    synchronized (connection) {
                        if (connection.isClosed() || state.receiveFinished || state.receiveStopped) {
                            return;
                        }
                        early = reassembler.nextIsEarly();
                        contiguous = reassembler.readContiguous();
                        if (contiguous != null && reassembler.isComplete() && early == reassembler.finIsEarly() && (connection.getHandshake().isSslEnabled() || connection.getSoConfig().isMessageMuxMode())) {
                            messageFin = true;
                            if (connection.getHandshake().isSslEnabled()) {
                                connection.settleReceiveDirection(state, state.finalSize);
                            }
                        }
                    }
                    if (contiguous == null) {
                        break;
                    }
                    ByteBuf buffer = ByteBufUtils.DEFAULT_ALLOCATOR.buffer(contiguous.length);
                    buffer.writeBytes(contiguous);
                    buffer.markWriter();
                    connection.getContext().notifyRcvChannelData(target.getChannelId(), QuicMessage.received(streamId, buffer, messageFin, early));
                }
                // The nested receive defers output while the channel monitor is held.
                connection.getContext().notifyRcvChannelData(target.getChannelId());
                if (connection.getHandshake().isSslEnabled()) {
                    synchronized (connection) {
                        if (!state.receiveFinished && !state.receiveStopped) {
                            connection.releaseReceiveCredit(state, contiguous.length);
                        }
                    }
                }
                if (messageFin) {
                    sentFinalMessage = true;
                    break;
                }
                if (connection.getSoConfig().isMessageMuxMode() && reassembler.hasContiguous()) {
                    this.receiveBacklog.block(streamId);
                    stalled = true;
                    break;
                }
            }

            if (!stalled && !stopInput && reassembler.isComplete()) {
                boolean notified = sentFinalMessage;
                if (!notified) {
                    synchronized (target) {
                        if (target.isClose() || receiveAdmissionClosed(target)) {
                            stopInput = true;
                        } else if (target.isReadBackpressured()) {
                            this.receiveBacklog.block(streamId);
                            stalled = true;
                        } else {
                            synchronized (connection) {
                                if (connection.isClosed() || state.receiveFinished || state.receiveStopped) {
                                    return;
                                }
                                if (connection.getHandshake().isSslEnabled()) {
                                    connection.settleReceiveDirection(state, state.finalSize);
                                }
                            }
                            connection.getContext().notifyRcvChannelData(target.getChannelId(), QuicMessage.received(streamId, ByteBuf.EMPTY, true, reassembler.finIsEarly()));
                            notified = true;
                        }
                    }
                    if (notified) {
                        connection.getContext().notifyRcvChannelData(target.getChannelId());
                    }
                }
                if (notified) {
                    if (stream != null || connection.getHandshake().isSslEnabled()) {
                        finishStreamInput(state, stream);
                    }
                    if (this.streamReassemblers.remove(streamId, reassembler)) {
                        reassembler.close();
                    }
                }
            }
            if (!stalled) {
                this.receiveBacklog.remove(streamId);
            }
        } finally {
            state.deliveryActive.set(false);
            if (stopInput && !connection.isClosed() && !state.receiveFinished && !state.receiveStopped) {
                connection.stopStreamReceive(streamId, 0, null);
            } else if (stalled || this.receiveBacklog.isBlocked(streamId)) {
                // A consumer can free a slot between the full check and wait registration.
                if (!target.isReadBackpressured()) {
                    resumePendingReads();
                }
            } else if (!connection.isClosed() && !state.receiveFinished && !state.receiveStopped && this.streamReassemblers.get(streamId) == reassembler && (reassembler.hasContiguous() || reassembler.isComplete())) {
                connection.getContext().submitSoTask(new SimpleTask(() -> deliver(streamId, state, reassembler, stream)), null).onFailed(failure -> IOUtils.closeQuietly(connection));
            }
        }
    }

    private void finishStreamInput(QuicStreamState state, QuicStreamChannel stream) {
        if (stream == null) {
            // A connection-mode message already carried FIN to the application.
            connection.finishReceiveDelivery(state);
            return;
        }
        try {
            stream.endPeerInput(() -> connection.finishReceiveDelivery(state));
        } catch (Throwable failure) {
            try {
                connection.getContext().notifyRcvChannelException(stream.getChannelId(), true, new SoInputCloseException("QUIC stream input close failed", failure));
            } finally {
                connection.finishReceiveDelivery(state);
            }
        }
    }

    private boolean receiveAdmissionClosed(NetChannel target) {
        return target instanceof QuicChannel ? ((QuicChannel) target).receiveAdmissionClosed() : ((QuicStreamChannel) target).receiveAdmissionClosed();
    }

    void resumePendingReads() {
        if (!this.receiveBacklog.scheduleWake()) {
            return;
        }
        connection.getContext().submitSoTask(new SimpleTask(() -> {
            int queued = this.receiveBacklog.beginWake();
            while (queued-- > 0) {
                Long streamId = this.receiveBacklog.poll();
                if (streamId == null) {
                    break;
                }
                QuicStreamState state = connection.streamState(streamId);
                QuicStreamReassembler reassembler = this.streamReassemblers.get(streamId);
                if (state != null && reassembler != null) {
                    deliver(streamId, state, reassembler, connection.findStream(streamId));
                    connection.sendReceiveCredits(state);
                    if (connection.getSoConfig().isMessageMuxMode() && connection.applicationChannel().isReadBackpressured()) {
                        break;
                    }
                }
            }
        }), null).onFailed(failure -> IOUtils.closeQuietly(connection));
    }
}
