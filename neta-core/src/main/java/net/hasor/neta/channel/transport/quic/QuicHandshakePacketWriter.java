/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import net.hasor.neta.channel.transport.quic.handshake.QuicHandshakeFlight;
import static net.hasor.neta.channel.transport.quic.QuicAsyncChannelHandshake.*;

/** Builds and commits handshake flights under the handshake monitor, including ACK, pacing and send-window decisions. */
final class QuicHandshakePacketWriter {
    private final QuicAsyncChannelHandshake handshake;
    private final QuicSentPacketTracker     sentPacketTracker;
    private final QuicAckTracker[]          handshakeAcks;
    private final QuicHandshakeFlight       handshakeFlight;
    private final QuicIdleTimer             idleTimer;
    private final QuicHandshakeRecovery     recovery;
    private       long                      handshakePacingDelayNanos;

    QuicHandshakePacketWriter(QuicAsyncChannelHandshake handshake, QuicSentPacketTracker tracker, QuicAckTracker[] acks, QuicHandshakeFlight flight, QuicIdleTimer idleTimer, QuicHandshakeRecovery recovery) {
        this.handshake = handshake;
        this.sentPacketTracker = tracker;
        this.handshakeAcks = acks;
        this.handshakeFlight = flight;
        this.idleTimer = idleTimer;
        this.recovery = recovery;
    }

    long pacingDelayNanos() {
        return this.handshakePacingDelayNanos;
    }

    boolean flush() throws Exception {
        this.handshakePacingDelayNanos = 0;
        if (handshake.isRecoveryStopped() || handshake.isAborted()) {
            return false;
        }

        boolean sent = this.handshakeFlight.flush((level, frame) -> send(level, frame, false));
        for (int level = LEVEL_INITIAL; level <= LEVEL_HANDSHAKE; level++) {
            if (this.handshakeAcks[level] != null && this.handshakeAcks[level].hasPendingAck() && handshake.getSendKeys(levelToState(level)) != null) {
                sent |= send(level, null, false);
            }
        }

        return sent;
    }

    boolean probe(int level) throws Exception {
        byte[] frame = this.sentPacketTracker.getProbePayload(level);
        if (frame != null && handshake.sendHandshakePacket(level, frame, true)) {
            this.handshakeFlight.acknowledge(level, frame);
            return true;
        }
        return (frame == null || handshake.amplificationLimited()) && handshake.sendHandshakePacket(level, QuicVarInt.encode(QuicFrameType.PING), true);
    }

    boolean send(int level, byte[] frame, boolean probe) throws Exception {
        byte[][] keys = handshake.getSendKeys(levelToState(level));
        if (handshake.isRecoveryStopped() || keys == null) {
            return false;
        }

        // RFC 9000 §14.1 permits a server to send an unpadded ACK-only Initial.
        boolean padInitial = level == LEVEL_INITIAL && (handshake.isClientMode() || frame != null);
        boolean inFlight = frame != null || padInitial;
        QuicAckTracker tracker = this.handshakeAcks[level];
        byte[] ack = tracker != null && tracker.hasPendingAck() ? tracker.encodeAckFrame(true) : null;
        boolean includeAck = ack != null && (frame == null || ack.length + frame.length <= handshake.handshakePayloadBudget(level));
        int minimumSize = padInitial ? QuicPathValidator.MIN_PATH_DATAGRAM : 0;
        int frameLength = frame == null ? 0 : frame.length;
        int packetSize = handshake.protectedHandshakeSize(level, frameLength + (includeAck ? ack.length : 0), minimumSize);
        long amplification = handshake.handshakeSendAllowance();
        boolean windowControlled = inFlight && !probe;
        long packetBudget = windowControlled ? Math.min(amplification, this.sentPacketTracker.sendAllowance(null)) : amplification;
        if (includeAck && frame != null && packetSize > packetBudget) {
            includeAck = false;
            packetSize = handshake.protectedHandshakeSize(level, frameLength, minimumSize);
        }
        if (packetSize > amplification) {
            return false;
        }
        if (windowControlled) {
            if (!this.sentPacketTracker.fitsSendWindow(packetSize, null)) {
                return false;
            }
            long pacingDelay = this.sentPacketTracker.pacingDelayNanos(packetSize, null);
            if (pacingDelay > 0) {
                if (this.handshakePacingDelayNanos == 0 || pacingDelay < this.handshakePacingDelayNanos) {
                    this.handshakePacingDelayNanos = pacingDelay;
                }
                this.sentPacketTracker.pacingLimitedWithDemand(this.handshakeFlight.queuedBytes());
                return false;
            }
        }
        byte[] payload = frame == null ? ack : includeAck ? concat(ack, frame) : frame;
        long pn = level == LEVEL_INITIAL ? handshake.nextInitialPacketNumber() : handshake.nextHandshakePacketNumber();
        handshake.checkHandshakeEncryption(level, false);
        byte[] packet = handshake.buildProtectedHandshakePacket(level, pn, payload, keys, minimumSize);
        int sent = handshake.sendPacket(packet);
        if (sent == 0) {
            return false;
        }

        this.idleTimer.sent(frame != null);
        if (frame != null) {
            this.recovery.recordElicitingSend();
        }
        this.sentPacketTracker.onPacketSent(level, pn, frame, sent, frame != null, inFlight);
        if (includeAck) {
            tracker.ackSent(pn, ack);
            tracker.commitGeneratedAck();
        }
        if (handshake.isClientMode() && level == LEVEL_HANDSHAKE) {
            // RFC 9001 Section 4.9.1: an ACK or probe also retires Initial keys, but a zero write does not.
            handshake.discardInitialKeys();
        }
        return true;
    }
}
