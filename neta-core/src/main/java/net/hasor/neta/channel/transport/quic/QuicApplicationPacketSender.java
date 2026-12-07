/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.io.IOException;
import java.net.PortUnreachableException;
import java.net.SocketAddress;
import java.nio.channels.ClosedChannelException;
import java.util.Arrays;
import net.hasor.cobble.logging.Logger;

/** Protects and sends application packets. The connection monitor serializes this sender. */
final class QuicApplicationPacketSender {
    private static final Logger                    logger = Logger.getLogger(QuicApplicationPacketSender.class);
    private final        boolean                   clientMode;
    private final        QuicAsyncChannelHandshake handshake;
    private final        QuicAckTracker            ackTracker;
    private final        QuicSentPacketTracker     sentPacketTracker;
    private final        QuicConnectionIdManager   cidManager;
    private final        QuicPathMtuDiscovery      pathMtu;
    private              long                      lastPacingDelayNanos;
    private              QuicClosingResponse       closingResponse;

    QuicApplicationPacketSender(boolean clientMode, QuicAsyncChannelHandshake handshake, QuicAckTracker ackTracker, QuicSentPacketTracker sentPacketTracker, QuicConnectionIdManager cidManager, QuicPathMtuDiscovery pathMtu) {
        this.clientMode = clientMode;
        this.handshake = handshake;
        this.ackTracker = ackTracker;
        this.sentPacketTracker = sentPacketTracker;
        this.cidManager = cidManager;
        this.pathMtu = pathMtu;
    }

    long pacingDelayNanos() {
        return this.lastPacingDelayNanos;
    }

    QuicClosingResponse closingResponse() {
        return this.closingResponse;
    }

    void clearClosingResponse() {
        this.closingResponse = null;
    }

    int send(byte[] payload, boolean probe, QuicPeerPath activePath, QuicPeerPath sendingPath, boolean standaloneAck, int mtuProbeSize, boolean mtuPathUnusable, boolean clientMigrationProbe, boolean preferredAddressProbe) throws Exception {
        this.lastPacingDelayNanos = 0;
        if (this.closingResponse != null) {
            return 0;
        }
        boolean ackEliciting = containsAckElicitingFrames(payload);
        boolean inFlight = ackEliciting || payload.length > 0 && payload[0] == QuicFrameType.PADDING;
        boolean alternate = !activePath.matches(sendingPath.socket, sendingPath.local, sendingPath.address);
        QuicSentPacketTracker.ProbeFlight probeFlight = alternate ? sendingPath.probeFlight : null;
        boolean closing = payload.length > 0 && QuicFrameType.isConnectionClose(payload[0]);
        if (!closing && mtuProbeSize == 0 && (mtuPathUnusable || !alternate && this.pathMtu != null && this.pathMtu.isUnusable())) {
            return 0;
        }
        boolean datagram = payload.length > 0 && QuicFrameType.isDatagram(payload[0]) && this.handshake.isSslEnabled();
        byte[] ackFrame = null;
        boolean marked = false;
        long pn;
        int sent;
        synchronized (this.handshake) {
            SocketAddress target = sendingPath.address;
            if (!alternate && activePath.needsCid) {
                byte[] cid = this.cidManager.cidForPeerAddress(sendingPath.socket, sendingPath.local, target, true);
                if (cid == null) {
                    return 0;
                }
                this.handshake.useRemoteApplicationCid(cid);
                activePath.needsCid = false;
            }
            byte[] alternateCid = alternate ? this.cidManager.cidForPeerAddress(sendingPath.socket, sendingPath.local, target, false) : null;
            if (alternate && alternateCid == null) {
                return 0;
            }
            QuicPathValidator budget = sendingPath.budget;
            int cidLength = alternateCid == null ? this.handshake.applicationDestinationCid().length : alternateCid.length;
            int packetSize = this.handshake.applicationPacketSize(payload.length, cidLength);
            int resetMinimum = (ackEliciting || closing) && this.handshake.isSslEnabled() && budget.isValidated() ? this.handshake.minimumResetTriggerSize() : 0;
            if (datagram && packetSize > QuicPathValidator.MIN_PATH_DATAGRAM) {
                int admission = this.pathMtu == null || alternate ? QuicPathMtuDiscovery.TOO_LARGE : this.pathMtu.request(packetSize);
                if (this.pathMtu != null) {
                    this.sentPacketTracker.getCongestionControl().updateMaxDatagramSize(this.pathMtu.currentSize());
                }
                if (admission == QuicPathMtuDiscovery.TOO_LARGE) {
                    throw new DatagramSizeException();
                }
                if (admission == QuicPathMtuDiscovery.SEARCHING) {
                    return 0;
                }
            }
            if (mtuProbeSize != 0) {
                packetSize = mtuProbeSize;
            }
            if (inFlight && !probe && !this.sentPacketTracker.fitsSendWindow(Math.max(packetSize, resetMinimum), probeFlight)) {
                return 0;
            }

            // ── Append ACK frame if needed ──────────────────────────────
            boolean pathProbe = payload.length == 9 && (payload[0] == QuicFrameType.PATH_CHALLENGE || payload[0] == QuicFrameType.PATH_RESPONSE);
            if (mtuProbeSize == 0 && !standaloneAck && !pathProbe && !closing && payload.length <= 1100 && (this.ackTracker.shouldSendAck() || !alternate && ackEliciting && this.ackTracker.hasPendingAck())) {
                byte[] candidate = this.ackTracker.encodeAckFrame(true);
                if (candidate != null && candidate.length + payload.length <= 1100) {
                    int combinedSize = this.handshake.applicationPacketSize(candidate.length + payload.length, cidLength);
                    if (budget.canSendBytes(combinedSize) && (!inFlight || probe || combinedSize <= this.sentPacketTracker.sendAllowance(probeFlight))) {
                        ackFrame = candidate;
                    }
                }
            }
            byte[] combinedPayload;
            if (ackFrame != null) {
                combinedPayload = new byte[ackFrame.length + payload.length];
                System.arraycopy(ackFrame, 0, combinedPayload, 0, ackFrame.length);
                System.arraycopy(payload, 0, combinedPayload, ackFrame.length, payload.length);
            } else {
                combinedPayload = payload;
            }

            synchronized (budget) {
                if (mtuProbeSize != 0) {
                    if (!budget.canSendBytes(mtuProbeSize)) {
                        return 0;
                    }
                    // Four plaintext bytes always leave enough data for header protection.
                    int overhead = this.handshake.applicationPacketSize(4) - 4;
                    combinedPayload = Arrays.copyOf(combinedPayload, mtuProbeSize - overhead);
                } else if (pathProbe && budget.canSendBytes(QuicPathValidator.MIN_PATH_DATAGRAM)) {
                    int padding = QuicPathValidator.MIN_PATH_DATAGRAM - packetSize;
                    combinedPayload = Arrays.copyOf(combinedPayload, combinedPayload.length + padding);
                } else if (packetSize < resetMinimum && (!closing || (this.sentPacketTracker.fitsSendWindow(resetMinimum, probeFlight) && this.sentPacketTracker.pacingDelayNanos(resetMinimum, probeFlight) == 0))) {
                    int minimumPayload = resetMinimum - this.handshake.applicationPacketOverhead(cidLength);
                    if (combinedPayload.length < minimumPayload) {
                        // Frames carrying implicit-length data must remain last in the packet.
                        byte[] padded = new byte[minimumPayload];
                        int type = payload[0] & 0xff;
                        boolean implicitLength = type == QuicFrameType.DATAGRAM || (QuicFrameType.isStream(type) && !QuicFrameType.streamLen(type));
                        int offset = implicitLength ? minimumPayload - combinedPayload.length : 0;
                        System.arraycopy(combinedPayload, 0, padded, offset, combinedPayload.length);
                        combinedPayload = padded;
                        inFlight = true; // A packet containing PADDING consumes congestion window.
                    }
                }
                if (this.handshake.isSslEnabled() && inFlight && !probe) {
                    int datagramSize = alternateCid == null ? this.handshake.applicationPacketSize(combinedPayload.length) : this.handshake.applicationPacketSize(combinedPayload.length, alternateCid.length);
                    if (!budget.canSendBytes(datagramSize)) {
                        return 0;
                    }
                    this.lastPacingDelayNanos = this.sentPacketTracker.pacingDelayNanos(datagramSize, probeFlight);
                    if (this.lastPacingDelayNanos > 0) {
                        return 0;
                    }
                }
                byte[] packet = alternateCid == null ? this.handshake.build1RttPacket(combinedPayload) : this.handshake.build1RttPacket(combinedPayload, alternateCid);
                pn = this.handshake.getLastSndAppPacketNumber();
                if (inFlight && !probe && !this.sentPacketTracker.fitsSendWindow(packet.length, probeFlight)) {
                    return 0;
                }
                if (!budget.canSendBytes(packet.length)) {
                    logger.debug("Anti-amplification limit reached; output deferred (" + packet.length + " bytes)");
                    return 0;
                }

                // The shared listener can send the protected close on the next incoming datagram
                // even if this first write cannot make progress.
                if (closing && !this.clientMode && this.handshake.isSslEnabled() && budget.isValidated()) {
                    this.closingResponse = new QuicClosingResponse(sendingPath.local, target, packet, this.sentPacketTracker.getBackedOffApplicationProbeTimeout());
                }

                try {
                    if (!alternate && !probe && !pathProbe && mtuProbeSize == 0 && ackEliciting && this.handshake.isSslEnabled() && this.sentPacketTracker.applicationEcn.mayMark()) {
                        sent = this.handshake.sendEct0Packet(sendingPath.socket, packet, target, sendingPath.local);
                        marked = sent > 0;
                        if (sent < 0) {
                            this.sentPacketTracker.applicationEcn.disable();
                            sent = this.handshake.sendPacket(sendingPath.socket, packet, target, sendingPath.local);
                        }
                    } else {
                        sent = this.handshake.sendPacket(sendingPath.socket, packet, target, sendingPath.local);
                    }
                } catch (IOException | java.nio.channels.UnsupportedAddressTypeException failure) {
                    if (mtuProbeSize != 0 && sendingPath.socket.isOpen() && failure instanceof IOException && !(failure instanceof PortUnreachableException) && !(failure instanceof ClosedChannelException)) {
                        // DatagramChannel does not distinguish EMSGSIZE from other local send errors.
                        this.pathMtu.probeSendFailed(mtuProbeSize);
                        logger.debug("Could not send QUIC path MTU probe: " + failure.getMessage());
                        return 0;
                    }
                    if (clientMigrationProbe) {
                        logger.debug("Unable to send QUIC local path challenge: " + failure.getMessage());
                        return 0;
                    }
                    if (!preferredAddressProbe) {
                        throw failure;
                    }
                    sendingPath.budget.close(failure);
                    return 0;
                }
                if (sent == 0) {
                    return 0;
                }

                if (alternateCid == null) {
                    this.cidManager.recordActiveCidSent(sendingPath.socket, sendingPath.local, target);
                } else {
                    this.cidManager.recordCidSent(alternateCid, sendingPath.socket, sendingPath.local, target);
                }
                budget.recordOutgoing(sent);
                if (pathProbe && payload[0] == QuicFrameType.PATH_CHALLENGE) {
                    budget.challengeSent(payload, sent);
                }
            }
            byte[] sentAck = standaloneAck ? payload : ackFrame;
            if (sentAck != null) {
                this.ackTracker.commitGeneratedAck();
                this.ackTracker.ackSent(pn, sentAck);
            }
            this.handshake.applicationPacketSent(pn, sentAck);
            if (mtuProbeSize != 0) {
                this.sentPacketTracker.onPmtuProbeSent(pn, sent);
                this.pathMtu.probeSent(pn, sent);
            } else {
                this.sentPacketTracker.onApplicationPacketSent(pn, reliablePayload(payload), sent, ackEliciting, inFlight, probeFlight, marked);
            }
        }
        return sent;
    }

    /**
     * Determines whether the payload contains ACK-eliciting frames, meaning frames other than
     * ACK, PADDING and CONNECTION_CLOSE. Internal sends contain one encoded frame;
     * any current ACK is appended separately and is never stored for retransmission.
     */
    static boolean containsAckElicitingFrames(byte[] payload) {
        if (payload.length == 0) {
            return false;
        }

        int type = (int) QuicVarInt.decode(payload, 0)[0];
        return type != QuicFrameType.ACK && type != QuicFrameType.ACK_ECN && type != QuicFrameType.PADDING && !QuicFrameType.isConnectionClose(type);
    }

    private static byte[] reliablePayload(byte[] frame) {
        long type = QuicVarInt.decode(frame, 0)[0];
        // Padding, pings and acknowledgments.
        if (type == QuicFrameType.PADDING || type == QuicFrameType.PING || type == QuicFrameType.ACK || type == QuicFrameType.ACK_ECN ||
                // Connection close and path validation.
                QuicFrameType.isConnectionClose(type) || type == QuicFrameType.PATH_CHALLENGE || type == QuicFrameType.PATH_RESPONSE ||
                // Unreliable datagrams.
                type == QuicFrameType.DATAGRAM || type == QuicFrameType.DATAGRAM_LEN) {
            return null;
        }

        return frame;
    }

    static final class DatagramSizeException extends IllegalArgumentException {
        DatagramSizeException() {
            super("Protected DATAGRAM exceeds the maximum UDP payload of the current path");
        }
    }
}
