/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.net.SocketTimeoutException;
import java.nio.channels.DatagramChannel;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.channel.DefaultSoTask;
import net.hasor.neta.channel.SoContextService;
import static net.hasor.neta.channel.transport.quic.QuicAsyncChannelHandshake.LEVEL_HANDSHAKE;
import static net.hasor.neta.channel.transport.quic.QuicAsyncChannelHandshake.LEVEL_INITIAL;

/** Enforces handshake deadlines and schedules TLS retransmissions under the handshake monitor. */
final class QuicHandshakeRecovery {
    private final QuicAsyncChannelHandshake handshake;
    private final QuicSentPacketTracker     sentPacketTracker;
    private final QuicIdleTimer             idleTimer;
    private final DatagramChannel           udpChannel;
    private final QuicSoConfig              soConfig;
    private final long                      handshakeStartNanos        = System.nanoTime();
    private       long                      lastElicitingHandshakeSend = this.handshakeStartNanos;
    private       boolean                   connectionOwnsIdleExpiry;
    private       Future<?>                 recoverySubmission;

    QuicHandshakeRecovery(QuicAsyncChannelHandshake handshake, QuicSentPacketTracker tracker, QuicIdleTimer idleTimer, DatagramChannel socket, QuicSoConfig config) {
        this.handshake = handshake;
        this.sentPacketTracker = tracker;
        this.idleTimer = idleTimer;
        this.udpChannel = socket;
        this.soConfig = config;
    }

    void transferIdleExpiry() {
        this.connectionOwnsIdleExpiry = true;
    }

    void recordElicitingSend() {
        this.lastElicitingHandshakeSend = System.nanoTime();
    }

    Future<?> detach() {
        Future<?> submission = this.recoverySubmission;
        this.recoverySubmission = null;
        return submission;
    }

    void start(SoContextService context, Consumer<Throwable> failureHandler) {
        if (handshake.isRecoveryStopped() || this.recoverySubmission != null) {
            return;
        }

        // Plaintext has no TLS recovery flights, but a lost Initial must still time out.
        boolean tls = handshake.isSslEnabled();
        long timeout = TimeUnit.MILLISECONDS.toNanos(soConfig.getConnectTimeoutMs());
        if (!tls && (!handshake.isClientMode() || timeout <= 0)) {
            return;
        }

        this.recoverySubmission = context.submitSoTask(new DefaultSoTask() {
            @Override
            protected void doWork(int retryCnt) {
                Throwable failure = null;
                synchronized (handshake) {
                    boolean handshakeFinished = handshake.isRecoveryStopped() || handshake.isEstablished() || handshake.isAborted();
                    if (handshakeFinished || !udpChannel.isOpen()) {
                        handshake.stopRecovery();
                        finishTask();
                        return;
                    }
                    try {
                        long remaining = timeout - (System.nanoTime() - handshakeStartNanos);
                        if (timeout > 0 && remaining <= 0) {
                            if (!handshake.isClientMode()) {
                                handshake.sendTransportClose(QuicErrorCode.CONNECTION_REFUSED, 0);
                                throw new SocketTimeoutException("QUIC listener handshake establishment timeout");
                            }
                            throw new SocketTimeoutException("QUIC client handshake establishment timeout");
                        }

                        if (!tls) {
                            delayTask((int) Math.max(1, TimeUnit.NANOSECONDS.toMillis(remaining)), TimeUnit.MILLISECONDS);
                        } else if (!connectionOwnsIdleExpiry && idleTimer.remainingMillis(sentPacketTracker.getBaseHandshakeProbeTimeout()) == 0) {
                            throw new SocketTimeoutException("QUIC handshake idle timeout");
                        } else {
                            delayTask(nextRecoveryDelay(), TimeUnit.NANOSECONDS);
                        }
                    } catch (Exception e) {
                        failure = e;
                        handshake.failRecovery(e);
                        finishTask();
                    }
                }
                if (failure != null) {
                    failureHandler.accept(failure);
                }
            }
        }, handshake);
        this.recoverySubmission.onFinal(future -> {
            if (future.getCause() != null) {
                synchronized (handshake) {
                    if (handshake.isRecoveryStopped()) {
                        return;
                    }
                    handshake.stopRecovery();
                }
                failureHandler.accept(future.getCause());
            }
        });
    }

    private int nextRecoveryDelay() throws Exception {
        for (int level = LEVEL_INITIAL; level <= LEVEL_HANDSHAKE; level++) {
            for (byte[] frame : sentPacketTracker.onLossTimeout(level).lostPayloads) {
                handshake.enqueueHandshake(level, frame);
            }
        }
        handshake.sendEarlyFlight();
        int firstProbeLevel = sentPacketTracker.expiredHandshakeProbeLevel();
        boolean probeSent = false;
        if (firstProbeLevel >= 0) {
            probeSent = handshake.sendHandshakeProbe(firstProbeLevel);
            int otherLevel = firstProbeLevel == LEVEL_INITIAL ? LEVEL_HANDSHAKE : LEVEL_INITIAL;
            if (sentPacketTracker.canSendCompanionProbe(otherLevel)) {
                probeSent |= handshake.sendHandshakeProbe(otherLevel);
            }
        }
        handshake.flushHandshakeOutput();
        // An Initial ACK is not proof that the server validated our address.
        // Only an unvalidated client can send a first probe.
        if (!sentPacketTracker.peerCompletedAddressValidation() && !probeSent && !sentPacketTracker.hasArmedLossTimer() &&
                // Existing handshake probes take precedence.
                sentPacketTracker.getProbePayload(LEVEL_INITIAL) == null && sentPacketTracker.getProbePayload(LEVEL_HANDSHAKE) == null &&
                // The probe timer must have elapsed.
                TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - lastElicitingHandshakeSend) >= sentPacketTracker.getHandshakeProbeTimeout()) {
            int level = handshake.hasClientHandshakeKeys() ? LEVEL_HANDSHAKE : LEVEL_INITIAL;
            probeSent = handshake.sendHandshakePacket(level, QuicVarInt.encode(QuicFrameType.PING), true);
        }
        if (probeSent) {
            sentPacketTracker.onPtoSent();
        }
        long delay = Math.min(sentPacketTracker.getRecoveryDelay(LEVEL_INITIAL), sentPacketTracker.getRecoveryDelay(LEVEL_HANDSHAKE));
        long delayNanos = TimeUnit.MILLISECONDS.toNanos(Math.max(1, Math.min(10, delay)));
        long pacingDelay = handshake.handshakePacingDelayNanos();
        if (pacingDelay > 0) {
            delayNanos = Math.min(delayNanos, pacingDelay);
        }
        return (int) delayNanos;
    }
}
