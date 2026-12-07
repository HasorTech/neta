/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.logging.Logger;

/** Tracks writers waiting for flow-control credit, their BLOCKED signals and wakeups. */
final class QuicBlockedWriters {
    private static final Logger                       logger            = Logger.getLogger(QuicBlockedWriters.class);
    private final        Map<Long, BasicFuture<Void>> creditWaiters     = new HashMap<>();
    private final        QuicBlockedSignal            connectionBlocked = new QuicBlockedSignal();
    private final        QuicChannelAsync             connection;
    private final        QuicConnectionCredit         credit;

    QuicBlockedWriters(QuicChannelAsync connection, QuicConnectionCredit credit) {
        this.connection = connection;
        this.credit = credit;
    }

    List<BasicFuture<Void>> detach() {
        List<BasicFuture<Void>> writers = new ArrayList<>(this.creditWaiters.values());
        this.creditWaiters.clear();
        return writers;
    }

    int size() {
        return this.creditWaiters.size();
    }

    private boolean hasSendCredit(QuicStreamState stream) {
        return this.credit.sendAllowance(stream, stream.getSendOffset()) > 0;
    }

    Future<Void> awaitStreamCredit(long streamId) {
        BasicFuture<Void> waiting;
        synchronized (connection) {
            QuicStreamState stream = connection.streamState(streamId);
            if (!connection.isOpen() || stream == null || stream.sendReset || hasSendCredit(stream)) {
                return null;
            }
            waiting = registerCreditWaiter(streamId);
        }
        waiting.onFinal(ignored -> {
            synchronized (connection) {
                this.creditWaiters.remove(streamId, waiting);
            }
        });
        connection.startRecovery();
        return waiting;
    }

    BasicFuture<Void> registerCreditWaiter(long streamId) {
        return this.creditWaiters.computeIfAbsent(streamId, ignored -> new BasicFuture<>());
    }

    void wakeClosedStreamWriter(long streamId) {
        BasicFuture<Void> waiting;
        synchronized (connection) {
            waiting = this.creditWaiters.remove(streamId);
        }
        if (waiting != null) {
            notifyCreditWriter(waiting);
        }
    }

    static void notifyCreditWriter(BasicFuture<Void> writer) {
        try {
            writer.completed(null);
        } catch (Throwable callbackFailure) {
            logger.error("QUIC write waiter listener threw", callbackFailure);
        }
    }

    private void wakeCreditWriters() {
        List<BasicFuture<Void>> ready = new ArrayList<>();
        synchronized (connection) {
            this.creditWaiters.entrySet().removeIf(entry -> {
                QuicStreamState stream = connection.streamState(entry.getKey());
                if (stream == null || hasSendCredit(stream)) {
                    ready.add(entry.getValue());
                    return true;
                }
                return false;
            });
        }
        for (BasicFuture<Void> writer : ready) {
            notifyCreditWriter(writer);
        }
    }

    void retryBlockedWriters() throws Exception {
        for (long streamId : this.creditWaiters.keySet()) {
            QuicStreamState stream = connection.streamState(streamId);
            if (stream != null && !hasSendCredit(stream)) {
                sendBlockedSignals(stream, stream.getSendOffset());
            }
        }
    }

    void lostBlockedFrame(byte[] frame) {
        if (frame[0] == QuicFrameType.DATA_BLOCKED) {
            this.connectionBlocked.lost(frame);
        } else {
            QuicStreamState stream = connection.streamState(QuicVarInt.decode(frame, 1)[0]);
            if (stream != null) {
                stream.blocked.lost(frame);
            }
        }
    }

    int sendBlockedSignals(QuicStreamState stream, long offset) throws Exception {
        int sent = 0;
        long now = System.nanoTime();
        boolean idle = !connection.getSentPacketTracker().hasInFlightApplicationPtoPackets();
        long interval = TimeUnit.MILLISECONDS.toNanos(connection.getSentPacketTracker().getApplicationProbeTimeout());
        if (this.credit.sendBlocked() && this.connectionBlocked.due(this.credit.peerLimit(), now, interval, idle)) {
            byte[] frame = new byte[1 + QuicVarInt.encodedLength(this.credit.peerLimit())];
            frame[0] = QuicFrameType.DATA_BLOCKED;
            QuicVarInt.encodeTo(frame, 1, this.credit.peerLimit());
            sent = connection.sendFrameLocked(frame);
            if (sent > 0) {
                this.connectionBlocked.sent(this.credit.peerLimit(), now, frame);
            }
        }
        if (offset >= stream.peerSendLimit && stream.blocked.due(stream.peerSendLimit, now, interval, idle)) {
            byte[] frame = new byte[1 + QuicVarInt.encodedLength(stream.streamId) + QuicVarInt.encodedLength(stream.peerSendLimit)];
            frame[0] = QuicFrameType.STREAM_DATA_BLOCKED;
            int limitOffset = 1 + QuicVarInt.encodeTo(frame, 1, stream.streamId);
            QuicVarInt.encodeTo(frame, limitOffset, stream.peerSendLimit);
            int written = connection.sendFrameLocked(frame);
            if (written > 0) {
                stream.blocked.sent(stream.peerSendLimit, now, frame);
                sent += written;
            }
        }
        return sent;
    }

    boolean receiveMaxData(long limit) {
        boolean increased;
        synchronized (connection) {
            increased = this.credit.raisePeerLimit(limit);
        }
        if (increased) {
            wakeCreditWriters();
        }
        return increased;
    }

    boolean raiseStreamCredit(long streamId, long maxStreamData, boolean hadState) {
        QuicStreamState state = connection.streamState(streamId);
        QuicStreamChannel stream = connection.findStream(streamId);
        boolean increased = state != null && maxStreamData > state.peerSendLimit;
        if (stream != null) {
            stream.updateMaxDataSize(maxStreamData);
        }
        if (state != null) {
            BasicFuture<Void> waiting = null;
            synchronized (connection) {
                if (maxStreamData > state.peerSendLimit) {
                    state.peerSendLimit = maxStreamData;
                    if (hasSendCredit(state)) {
                        waiting = this.creditWaiters.remove(streamId);
                    }
                }
            }
            state.updateMaxDataSize(maxStreamData);
            if (waiting != null) {
                notifyCreditWriter(waiting);
            }
        }
        return !hadState && state != null || increased;
    }
}
