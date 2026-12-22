/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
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
        return this.streamReassemblers.computeIfAbsent(streamId, ignored -> {
            return new QuicStreamReassembler(this.streamPageBudget);
        });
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
        boolean multiplexed = connection.getSoConfig().isMessageMuxMode();
        NetChannel target = multiplexed ? connection.applicationChannel() : stream;
        if (target == null) {
            return;
        }

        if (!state.deliveryActive.compareAndSet(false, true)) {
            this.receiveBacklog.block(streamId);
            if (state.deliveryActive.get()) {
                return;
            }

            // Delivery finished while this stream was being registered for a retry.
            if (connection.isClosed() || state.receiveFinished || state.receiveStopped || this.streamReassemblers.get(streamId) != reassembler) {
                this.receiveBacklog.remove(streamId);
            } else if (!target.isReadBackpressured()) {
                resumePendingReads();
            }
            return;
        }

        CompletableFuture<Void> delivery = null;
        boolean stalled = false;
        boolean stopInput = false;
        try {
            boolean tls = connection.getHandshake().isSslEnabled();
            while (true) {
                byte[] contiguous;
                boolean messageFin;
                boolean early;
                synchronized (target) {
                    if (target.isClose() || receiveAdmissionClosed(target)) {
                        stopInput = true;
                        break;
                    }
                    if (target.isReadBackpressured()) {
                        this.receiveBacklog.block(streamId);
                        stalled = true;
                        return;
                    }

                    synchronized (connection) {
                        if (connection.isClosed() || state.receiveFinished || state.receiveStopped) {
                            return;
                        }

                        early = reassembler.nextIsEarly();
                        contiguous = reassembler.readContiguous();
                        boolean complete = reassembler.isComplete();
                        if (contiguous == null && !complete) {
                            break;
                        }

                        // A standalone FIN carries its own 0-RTT flag. Coalesce only matching fragments.
                        if (contiguous == null) {
                            early = reassembler.finIsEarly();
                            messageFin = true;
                        } else {
                            messageFin = complete && early == reassembler.finIsEarly() && (tls || multiplexed);
                        }
                        if (messageFin && tls) {
                            connection.settleReceiveDirection(state, state.finalSize);
                        }
                    }

                    ByteBuf buffer = ByteBuf.EMPTY;
                    if (contiguous != null) {
                        buffer = ByteBufUtils.DEFAULT_ALLOCATOR.buffer(contiguous.length);
                        buffer.writeBytes(contiguous);
                        buffer.markWriter();
                    }
                    QuicMessage msg = QuicMessage.received(streamId, buffer, messageFin, early);
                    connection.getContext().notifyRcvChannelData(target.getChannelId(), msg);
                }

                // The nested receive defers output while the channel monitor is held.
                connection.getContext().notifyRcvChannelData(target.getChannelId());
                if (messageFin) {
                    if (stream != null || tls) {
                        finishStreamInput(state, stream);
                    }
                    if (this.streamReassemblers.remove(streamId, reassembler)) {
                        reassembler.close();
                    }
                    break;
                }

                if (tls) {
                    synchronized (connection) {
                        if (!state.receiveFinished && !state.receiveStopped) {
                            connection.releaseReceiveCredit(state, contiguous.length);
                        }
                    }
                }
                if (!multiplexed) {
                    continue;
                }

                if (tls) {
                    // Allow the subscription to stop this stream before its next chunk.
                    var published = target.whenEventsDelivered();
                    if (!published.isDone()) {
                        delivery = published;
                        return;
                    }
                }

                if (reassembler.hasContiguous()) {
                    this.receiveBacklog.block(streamId);
                    stalled = true;
                    return;
                }
            }
            this.receiveBacklog.remove(streamId);
        } finally {
            if (delivery != null) {
                delivery.thenRun(() -> resumeAfterCallback(streamId, state, reassembler, target));
            } else {
                state.deliveryActive.set(false);
                boolean receiveOpen = !connection.isClosed() && !state.receiveFinished && !state.receiveStopped;
                if (stopInput && receiveOpen) {
                    connection.stopStreamReceive(streamId, 0, null);
                } else if (stalled || this.receiveBacklog.isBlocked(streamId)) {
                    // A consumer can free a slot between the full check and wait registration.
                    if (!target.isReadBackpressured()) {
                        resumePendingReads();
                    }
                } else if (receiveOpen && this.streamReassemblers.get(streamId) == reassembler && //
                        (reassembler.hasContiguous() || reassembler.isComplete())) {
                    connection.getContext().submitSoTask(new SimpleTask(() -> {
                        deliver(streamId, state, reassembler, stream);
                    }), null).onFailed(failure -> {
                        IOUtils.closeQuietly(connection);
                    });
                }
            }
        }
    }

    private void resumeAfterCallback(long streamId, QuicStreamState state, QuicStreamReassembler reassembler, NetChannel target) {
        if (!connection.isClosed() && !state.receiveFinished && !state.receiveStopped && this.streamReassemblers.get(streamId) == reassembler && (reassembler.hasContiguous() || reassembler.isComplete())) {
            this.receiveBacklog.block(streamId);
        }
        state.deliveryActive.set(false);
        if (!target.isReadBackpressured()) {
            resumePendingReads();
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
