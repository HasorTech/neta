/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.io.IOUtils;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.channel.DefaultSoTask;
import net.hasor.neta.channel.SoCloseException;
import net.hasor.neta.channel.transport.quic.QuicPendingControls.PendingControl;
import net.hasor.neta.channel.transport.quic.QuicPings.PendingPing;
import net.hasor.neta.channel.transport.quic.frame.QuicAckFrame;

/** Schedules application-space recovery and owns the retransmission queue under the connection monitor. */
final class QuicApplicationRecovery {
    private static final Logger                      logger        = Logger.getLogger(QuicApplicationRecovery.class);
    private final        QuicChannelAsync            connection;
    private final        QuicBlockedWriters          writers;
    private final        QuicPaths                   paths;
    private final        QuicSentPacketTracker       sentPackets;
    private final        QuicPathMtuDiscovery        pathMtu;
    private final        QuicApplicationPacketSender packetSender;
    private final        QuicPings                   pings;
    private final        QuicPendingControls         pendingControls;
    private final        QuicClientMigration         clientMigration;
    private final        ArrayDeque<byte[]>          recoveryQueue = new ArrayDeque<>();
    private              RecoveryTask                recoveryTask;

    QuicApplicationRecovery(QuicChannelAsync connection, QuicPaths paths, QuicPathMtuDiscovery pathMtu, QuicApplicationPacketSender packetSender, QuicPings pings, QuicPendingControls pendingControls, QuicClientMigration clientMigration, QuicBlockedWriters writers) {
        this.connection = connection;
        this.writers = writers;
        this.paths = paths;
        this.sentPackets = connection.getSentPacketTracker();
        this.pathMtu = pathMtu;
        this.packetSender = packetSender;
        this.pings = pings;
        this.pendingControls = pendingControls;
        this.clientMigration = clientMigration;
    }

    Future<?> detach() {
        Future<?> submission = this.recoveryTask == null ? null : this.recoveryTask.future;
        this.recoveryTask = null;
        this.recoveryQueue.clear();
        return submission;
    }

    void enqueue(List<byte[]> frames) {
        this.recoveryQueue.addAll(frames);
    }

    void discardObsolete() {
        this.recoveryQueue.removeIf(connection::obsoleteFrame);
    }

    void start() {
        RecoveryTask task;
        synchronized (connection) {
            boolean recoveryUnavailable = this.recoveryTask != null || connection.isClosed() || !connection.ownerUdp().isOpen();
            if (recoveryUnavailable || !connection.getHandshake().canUseApplicationData() || connection.applicationChannel() == null) {
                return;
            }

            task = new RecoveryTask();
            this.recoveryTask = task;
        }
        Future<?> submission = connection.getContext().submitSoTask(task, connection);
        boolean obsolete;
        synchronized (connection) {
            task.future = submission;
            obsolete = this.recoveryTask != task;
        }
        if (obsolete) {
            submission.cancel(false);
        }
        submission.onFinal(future -> {
            synchronized (connection) {
                if (recoveryTask != task) {
                    return;
                }
                recoveryTask = null;
            }
            if (future.getCause() != null) {
                logger.error("QUIC recovery task failed", future.getCause());
                IOUtils.closeQuietly(connection);
            }
        });
    }

    boolean receiveApplicationAck(QuicAckFrame ack, QuicPeerPath path, long receivedAt) throws QuicException {
        QuicSentPacketTracker.AckResult ackResult;
        // Window reopening must not interleave with a queued control's cancellation check.
        synchronized (connection) {
            synchronized (connection.getHandshake()) {
                long delayUs = connection.getHandshake().peerAckDelayMicros(ack);
                ackResult = sentPackets.onAckReceivedAt(QuicSentPacketTracker.APPLICATION, ack.getRanges(), ack, path == null || path == this.paths.active(), delayUs, TimeUnit.NANOSECONDS.toMillis(receivedAt));
                connection.getAckTracker().confirmAcks(ack.getRanges());
                connection.getHandshake().applicationPacketAcknowledged(ackResult.largestNewlyAcked);
            }
            queueRecovery(ackResult);
        }
        // ── Notify pending PING RTT waiters ─────────────────────────
        List<PendingPing> acknowledgedPings;
        synchronized (connection) {
            acknowledgedPings = this.pings.detachAcknowledged(ack.getRanges());
        }
        QuicPings.complete(acknowledgedPings, receivedAt);
        return ackResult.largestNewlyAcked >= 0 || acknowledgedPings != null;
    }

    private void queueRecovery(QuicSentPacketTracker.AckResult result) {
        if (connection.isClosed()) {
            return;
        }

        if (this.pathMtu != null) {
            this.pathMtu.pathPacketsAcked(result.largestSmallAck, result.largestBaseAck);
            for (QuicSentPacketTracker.PmtuProbeEvent event : result.pmtuEvents) {
                if (event.acknowledged) {
                    this.pathMtu.probeAcked(event.packetNumber);
                } else {
                    this.pathMtu.probeLost(event.packetNumber);
                }
            }
            if (this.pathMtu.isUnusable()) {
                this.paths.rejectMtu(this.paths.active());
            }
            this.pathMtu.largeDatagramLost(result.largestLostDatagram);
            connection.getCongestionControl().updateMaxDatagramSize(this.pathMtu.currentSize());
        }
        if (!result.ackedPayloads.isEmpty()) {
            this.recoveryQueue.removeAll(result.ackedPayloads);
            boolean retirementAcked = false;
            for (byte[] frame : result.ackedPayloads) {
                if (frame.length != 0 && (frame[0] & 255) == QuicFrameType.RETIRE_CONNECTION_ID) {
                    retirementAcked |= connection.getCidManager().acknowledgeRetirement(frame);
                } else if (connection.getHandshake().isSslEnabled()) {
                    connection.acknowledgeStreamOutput(frame);
                }
            }
            if (retirementAcked && !this.clientMigration.pending()) {
                connection.retireUnusedPathCids().forEach(frame -> connection.sendControlFrame(frame, null));
            }
        }
        for (byte[] frame : result.lostPayloads) {
            if (frame[0] == QuicFrameType.DATA_BLOCKED || frame[0] == QuicFrameType.STREAM_DATA_BLOCKED) {
                writers.lostBlockedFrame(frame);
            } else if (!connection.obsoleteFrame(frame) && !this.recoveryQueue.contains(frame)) {
                this.recoveryQueue.addLast(frame);
            }
        }
    }

    private long recoverLostPackets(long pacingDelay) throws Exception {
        queueRecovery(sentPackets.onLossTimeout(QuicSentPacketTracker.APPLICATION));
        for (int i = 0; i < 2 && !recoveryQueue.isEmpty(); i++) {
            byte[] frame = recoveryQueue.peekFirst();
            if (!connection.obsoleteFrame(frame) && connection.sendFrameLocked(frame) <= 0) {
                if (packetSender.pacingDelayNanos() > 0) {
                    pacingDelay = Math.min(pacingDelay, packetSender.pacingDelayNanos());
                }
                break;
            }

            recoveryQueue.removeFirst();
        }
        if (sentPackets.isPtoExpired()) {
            byte[] probe = sentPackets.getProbePayload(QuicSentPacketTracker.APPLICATION);
            if (probe == null || probe[0] == QuicFrameType.DATA_BLOCKED || probe[0] == QuicFrameType.STREAM_DATA_BLOCKED || connection.obsoleteFrame(probe)) {
                probe = QuicVarInt.encode(QuicFrameType.PING);
            }
            if (connection.sendFrameLocked(probe, true) > 0) {
                sentPackets.onPtoSent();
            }
        }
        return pacingDelay;
    }

    private void maintainPaths() {
        QuicPeerPath previous = connection.previousPathProbe();
        if (previous != null) {
            connection.maintainPreviousPath(previous, System.nanoTime());
        }
        connection.retryPathChallenge(paths.active(), System.nanoTime());
        QuicPeerPath alternate = paths.alternate();
        if (alternate != null && alternate != previous) {
            connection.retryPathChallenge(alternate, System.nanoTime());
        }
        clientMigration.retryChallenges();
    }

    private final class RecoveryTask extends DefaultSoTask {
        private Future<?> future;

        @Override
        protected void doWork(int retryCnt) {
            Exception failure = null;
            boolean connectionClosed = false;
            List<PendingPing> expired = null;
            List<PendingControl> sentControls = null;
            List<PendingControl> supersededControls = null;
            QuicPeerPath unusableMtuPath = null;
            synchronized (connection) {
                if (recoveryTask != this) {
                    finishTask();
                    return;
                }
                if (!connection.isOpen()) {
                    recoveryTask = null;
                    finishTask();
                    connectionClosed = true;
                } else {
                    try {
                        long pacingDelay = Long.MAX_VALUE;
                        for (int remaining = pendingControls.size(); remaining > 0; remaining--) {
                            PendingControl pending = pendingControls.peekFirst();
                            boolean staleChallenge = pending.managedChallenge && !(pending.path == null ? paths.active() : pending.path).budget.isCurrentChallenge(pending.frame);
                            boolean unusablePath = pending.path != null && paths.mtuUnusable(pending.path);
                            boolean obsoletePath = !connection.isLiveControlPath(pending.path);
                            boolean obsolete = connection.obsoleteFrame(pending.frame);
                            if (!staleChallenge && !obsoletePath && !unusablePath && (pending.future == null || !pending.future.isDone())) {
                                if (!obsolete && connection.sendFrameLocked(pending.frame, false, pending.path) <= 0) {
                                    if (packetSender.pacingDelayNanos() > 0) {
                                        pacingDelay = Math.min(pacingDelay, packetSender.pacingDelayNanos());
                                    }
                                    // Paths have independent amplification budgets. A blocked active
                                    // path must not prevent responses from using another path.
                                    pendingControls.rotateHead();
                                    continue;
                                }

                                if (sentControls == null) {
                                    sentControls = new ArrayList<>();
                                }
                                sentControls.add(pending);
                            } else if (pending.future != null && !pending.future.isDone()) {
                                if (supersededControls == null) {
                                    supersededControls = new ArrayList<>();
                                }
                                supersededControls.add(pending);
                            }
                            pendingControls.removeFirst();
                        }
                        pacingDelay = recoverLostPackets(pacingDelay);
                        writers.retryBlockedWriters();
                        connection.sendPendingAckLocked();
                        long now = System.nanoTime();
                        while (pings.hasWaiting()) {
                            PendingPing ping = pings.firstWaiting();
                            if (ping.future.isDone()) {
                                pings.removeFirstWaiting();
                            } else if (ping.timedOut(now)) {
                                pings.removeFirstWaiting();
                                if (expired == null) {
                                    expired = new ArrayList<>();
                                }
                                expired.add(ping);
                            } else if (connection.sendFrameLocked(new byte[] { QuicFrameType.PING }) == 0) {
                                if (packetSender.pacingDelayNanos() > 0) {
                                    pacingDelay = Math.min(pacingDelay, packetSender.pacingDelayNanos());
                                }
                                break;
                            } else {
                                pings.removeFirstWaiting();
                                connection.recordPingSent(ping);
                            }
                        }
                        if (pathMtu != null && connection.getHandshake().isEstablished() && paths.active().budget.isValidated()) {
                            int probeSize = pathMtu.nextProbeSize();
                            if (probeSize != 0 && connection.sendFrameLocked(new byte[] { QuicFrameType.PING }, false, null, false, probeSize) == 0) {
                                pathMtu.probeDeferred();
                            }
                        }
                        expired = pings.detachExpired(now, expired);
                        long delay = Math.min(sentPackets.getRecoveryDelay(QuicSentPacketTracker.APPLICATION), connection.getHandshake().applicationKeyExpiryDelay());
                        if (pathMtu != null) {
                            delay = Math.min(delay, pathMtu.nextDelayMillis());
                            connection.getCongestionControl().updateMaxDatagramSize(pathMtu.currentSize());
                            if (pathMtu.isUnusable()) {
                                unusableMtuPath = paths.active();
                            }
                        }
                        reschedule(delay, pacingDelay);
                    } catch (Exception e) {
                        connection.markOutputClosed();
                        failure = e;
                        recoveryTask = null;
                        finishTask();
                    }
                }
            }
            if (unusableMtuPath != null) {
                connection.abandonPeerPath(unusableMtuPath, true);
            }
            maintainPaths();
            if (connectionClosed) {
                IOUtils.closeQuietly(connection);
            }
            if (failure != null) {
                connection.failOutput(failure);
            }
            if (sentControls != null) {
                for (PendingControl control : sentControls)
                    connection.completeControl(control.future, null);
            }
            if (supersededControls != null) {
                for (PendingControl control : supersededControls)
                    connection.completeControl(control.future, new SoCloseException("QUIC path validation superseded"));
            }
            QuicPings.timeout(expired);
        }

        private void reschedule(long delay, long pacingDelay) {
            boolean alternateProbePending = paths.alternate() != null && paths.alternate().budget.hasPendingChallenge();
            boolean noRecoveryWork = delay == Long.MAX_VALUE && recoveryQueue.isEmpty() && !paths.active().budget.hasPendingChallenge() && !alternateProbePending && connection.previousPathProbe() == null && !clientMigration.pending();
            if (noRecoveryWork &&
                    // There may still be acknowledgments, control frames, or ping deadlines.
                    !connection.getAckTracker().hasPendingAck() && pendingControls.isEmpty() && pings.isEmpty() && writers.size() == 0) {
                recoveryTask = null;
                finishTask();
            } else {
                long pollDelay = TimeUnit.MILLISECONDS.toNanos(Math.max(1, Math.min(10, delay)));
                long ackDelay = connection.getAckTracker().remainingAckDelayNanos();
                // An expired ACK still pending after this pass needs a write retry.
                long next = Math.min(pollDelay, ackDelay == 0 ? TimeUnit.MILLISECONDS.toNanos(1) : ackDelay);
                delayTask((int) Math.min(next, pacingDelay), TimeUnit.NANOSECONDS);
            }
        }
    }
}
