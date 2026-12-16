/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.util.Arrays;
import net.hasor.cobble.ArrayUtils;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.io.IOUtils;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.quic.handshake.QuicDeferredHandshakePackets;
import net.hasor.neta.channel.transport.quic.packet.QuicRetryPacket;
import net.hasor.neta.channel.transport.quic.packet.QuicVersionNegotiation;
import net.hasor.neta.channel.transport.quic.parameter.QuicVersionInformation;
import net.hasor.neta.channel.transport.udp.UdpAsyncClientChannel;
import net.hasor.neta.channel.transport.udp.UdpSoConfigUtils;
import net.hasor.neta.channel.transport.udp.UdpTransport;

/**
 * Client-side QUIC channel built on top of UDP client transport.
 * <p>
 * It is responsible for the client flow before connection establishment: opening the underlying UDP socket, driving
 * {@link QuicAsyncChannelHandshake}, processing Version Negotiation, Initial, Handshake, and early 1-RTT responses,
 * and promoting the transport layer to {@link QuicChannelAsync}/{@link QuicChannel} only after the handshake reaches
 * the stage where the public connection object can be initialized.
 * <pre>
 *   UDP connect
 *      +--> create QuicAsyncChannelHandshake
 *      +--> send client Initial
 *      +--> process server Initial / Handshake / HANDSHAKE_DONE
 *      +--> build QuicChannelAsync
 *      +--> init public QuicChannel pipeline
 *      +--> complete user future
 * </pre>
 * <p>
 * It is a temporary bootstrap object rather than a long-lived API exposed to the application layer. User code usually obtains the final {@link QuicChannel}, not this class itself.
 * @author 赵永春 (zyc@hasor.net)
 */
class QuicAsyncClientChannel extends UdpAsyncClientChannel {
    private final        QuicProvider.EndpointSettings endpoint;
    private static final Logger                        logger = Logger.getLogger(QuicAsyncClientChannel.class);
    private volatile     QuicAsyncChannelHandshake     handshake;
    private              QuicChannelAsync              connAsync;
    private              ProtoInitializer              pendingInitializer;
    private              Future<NetChannel>            pendingFuture;
    private              int                           originalVersion;
    private              boolean                       versionNegotiated;
    private              boolean                       peerPacketProcessed;
    private final        QuicDeferredHandshakePackets  deferredHandshakePackets;

    protected QuicAsyncClientChannel(long channelId, DatagramChannel channel, SoContext context, SocketAddress remoteAddress, QuicSoConfig soConfig) throws IOException {
        this(channelId, channel, context, remoteAddress, soConfig, new QuicDeferredHandshakePackets());
    }

    QuicAsyncClientChannel(long channelId, DatagramChannel channel, SoContext context, SocketAddress remoteAddress, QuicSoConfig soConfig, QuicDeferredHandshakePackets deferred) throws IOException {
        super(channelId, channel, context, remoteAddress, soConfig);
        this.deferredHandshakePackets = deferred;
        this.endpoint = QuicProvider.configureDatagramChannel(this.transport, soConfig);
    }

    void attachConnection(QuicAsyncChannelHandshake promotedHandshake, QuicChannelAsync connection, Future<NetChannel> completion) {
        this.pendingFuture = completion;
        this.handshake = promotedHandshake;
        this.connAsync = connection;
    }

    QuicAsyncChannelHandshake handshake() {
        return this.handshake;
    }

    boolean hasProcessedPeerPacket() {
        return this.peerPacketProcessed;
    }

    @Override
    public void close() throws IOException {
        this.deferredHandshakePackets.close();
        QuicAsyncChannelHandshake active = this.handshake;
        if (active != null) {
            active.stopRecovery();
            active.destroyApplicationKeys();
        }

        try {
            super.close();
        } finally {
            Future<NetChannel> pending = this.pendingFuture;
            if (pending != null && !pending.isDone()) {
                pending.failed(new SoCloseException("QUIC connection closed during handshake"));
            }
        }
    }

    private QuicSoConfig quicSoConfig() {
        return (QuicSoConfig) this.soConfig;
    }

    //

    @Override
    public void connectTo(ProtoInitializer initializer, Future<NetChannel> future) {
        // ── 1. Connect UDP transport ─────────────────────────────────
        try {
            this.transport.connect(this.remoteAddress);
        } catch (Throwable e) {
            logger.error("ERROR: ConnectFailed, " + e.getMessage(), e);
            future.failed(e);
            return;
        }

        // ── 2. Create handshake handler ──────────────────────────────
        QuicSoConfig quicConfig = quicSoConfig();
        this.handshake = new QuicAsyncChannelHandshake(true, quicConfig, this.endpoint, quicConfig.getQuicVersion(), this.channel, this.remoteAddress, this.context.getConfig().isPrintLog());
        this.originalVersion = this.handshake.getQuicVersion().getVersion();
        this.pendingInitializer = initializer;
        this.pendingFuture = future;
        future.onFinal(completed -> {
            this.deferredHandshakePackets.close();
            QuicAsyncChannelHandshake active = this.handshake;
            if (active != null && !active.isEstablished()) {
                active.stopRecovery();
                active.destroyApplicationKeys();
                if (this.connAsync != null) {
                    IOUtils.closeQuietly(this.connAsync);
                }
            }
        });

        // ── 3. Initiate handshake ────────────────────────────────────
        try {
            this.handshake.initTlsEngine();
            this.handshake.initiateClientHandshake(this.remoteAddress);
            this.handshake.startRecovery(this.context, future::failed);
        } catch (Throwable e) {
            logger.error("ERROR: QUIC handshake initiation failed, " + e.getMessage(), e);
            future.failed(e);
            return;
        }

        // ── 4. Start receive loop for server responses ───────────────
        this.transport.startReceiveLoop((remote, packet) -> {
            onQuicDatagram(this.channel, remote, packet);
        }, () -> !this.transport.isOpen(), () -> {
            logger.info("rcv(" + this.channelId + ") close from local.");
            if (this.connAsync != null) {
                this.context.notifyChannelClose(this.connAsync.getChannelId(), false);
            }
            if (!this.pendingFuture.isDone()) {
                this.pendingFuture.failed(new SoCloseException("QUIC transport closed before confirmation"));
            }
        }, (e) -> {
            SoRcvException err = new SoRcvException(e.getMessage(), e);
            // Closing the socket may interrupt a receive after the channel has unregistered.
            QuicChannel channel = this.connAsync == null ? null : this.connAsync.applicationChannel();
            if (channel != null) {
                this.context.notifyRcvChannelException(channel, err);
            }
            if (!this.pendingFuture.isDone()) {
                this.pendingFuture.failed(err);
            }
        });
    }

    /**
     * Handles inbound datagrams during the handshake phase and after connection establishment.
     */
    synchronized void onQuicDatagram(DatagramChannel socket, SocketAddress remoteAddr, ByteBuffer data) throws IOException {
        if (!data.hasRemaining()) {
            return;
        }

        boolean bootstrapSocket = socket == this.channel;
        if (!bootstrapSocket && (this.connAsync == null || !this.handshake.isEstablished())) {
            return;
        }

        long receivedAt = System.nanoTime();
        boolean knownPath = this.connAsync == null ? this.remoteAddress.equals(remoteAddr) : this.connAsync.clientReceivePath(socket, remoteAddr) != null;
        if (this.connAsync == null && !knownPath) {
            return;
        }

        byte[] rawData = new byte[data.remaining()];
        data.get(rawData);
        if ((QuicPacket.isLongHeader(rawData) || !knownPath) && receiveStatelessReset(remoteAddr, rawData)) {
            return;
        }
        if (!knownPath) {
            return;
        }
        if (bootstrapSocket) {
            this.handshake.recordReceivedDatagram(rawData.length);
        }

        // A datagram may retain long-header packets before a final 1-RTT packet.
        boolean longHeader = QuicPacket.isLongHeader(rawData);
        if (longHeader) {
            if (bootstrapSocket && this.remoteAddress.equals(remoteAddr)) {
                processLongHeaderResponse(rawData, remoteAddr, receivedAt);
            }
        } else if (this.connAsync != null) {
            dispatchAppData(socket, rawData, remoteAddr, receivedAt);
        }
    }

    private boolean receiveStatelessReset(SocketAddress remoteAddr, byte[] datagram) {
        if (this.connAsync == null || this.endpoint.sslConfig == null || !this.connAsync.matchesStatelessResetToken(datagram, remoteAddr)) {
            return false;
        }

        this.connAsync.enterDrainingSilently("Stateless Reset received (RFC 9000 §10.3.1)");
        if (!this.pendingFuture.isDone()) {
            this.pendingFuture.failed(new SoCloseException("Stateless Reset before handshake confirmation"));
        }
        return true;
    }

    /**
     * Handles Long Header responses from the server during the handshake phase, such as Initial, Handshake, or Version Negotiation.
     */
    private void processLongHeaderResponse(byte[] rawData, SocketAddress remoteAddr, long receivedAt) {
        if (this.handshake.isAborted() || this.handshake.isRecoveryStopped() && !this.handshake.isEstablished()) {
            return;
        }

        // ── Version Negotiation (RFC 9000 §6) ─────────────────────────────────
        if (QuicVersionNegotiation.matchesHeader(rawData)) {
            processVersionNegotiation(rawData);
            return;
        }

        // ── Retry (RFC 9000 §17.2.5, RFC 9001 §5.8) ──────────────────────────
        if (QuicRetryPacket.matchesHeader(rawData)) {
            if (!this.handshake.isEstablished()) {
                processRetry(rawData);
            }
            return;
        }

        try {
            int offset = 0;
            byte[] datagramDcid = null;
            while (offset < rawData.length) {
                if (!QuicPacket.isLongHeader(rawData[offset])) {
                    if (this.connAsync != null && datagramDcid != null && datagramDcid.length == this.endpoint.cidLength && datagramDcid.length <= rawData.length - offset - 1 && Arrays.equals(datagramDcid, 0, datagramDcid.length, rawData, offset + 1, offset + 1 + datagramDcid.length)) {
                        dispatchAppData(this.channel, Arrays.copyOfRange(rawData, offset, rawData.length), remoteAddr, receivedAt);
                    }
                    return;
                }

                QuicPacket.ParsedPacket parsed = QuicPacket.parseLongHeaderInDatagram(rawData, offset, rawData.length - offset);
                if (parsed == null) {
                    return;
                }

                parsed.receivedAt = receivedAt;
                int packetOffset = offset;
                int nextOffset = parsed.headerLength + parsed.payloadLength;
                if (nextOffset <= offset || nextOffset > rawData.length) {
                    return;
                }

                offset = nextOffset;
                if (datagramDcid == null) {
                    datagramDcid = parsed.dcid;
                }
                if (parsed.discardLongHeader || !Arrays.equals(datagramDcid, parsed.dcid)) {
                    continue;
                }
                if (this.handshake.isEstablished() || !this.handshake.acceptsClientHandshakePacket(parsed) || !Arrays.equals(parsed.dcid, this.handshake.getLocalCid())) {
                    continue;
                }

                int level;
                if (parsed.packetType == QuicPacket.TYPE_INITIAL) {
                    level = QuicAsyncChannelHandshake.LEVEL_INITIAL;
                } else if (parsed.packetType == QuicPacket.TYPE_HANDSHAKE) {
                    level = QuicAsyncChannelHandshake.LEVEL_HANDSHAKE;
                } else {
                    continue;
                }

                if (this.endpoint.sslConfig != null) {
                    if (level == QuicAsyncChannelHandshake.LEVEL_HANDSHAKE && !this.handshake.hasHandshakeKeys()) {
                        this.deferredHandshakePackets.offer(rawData, packetOffset, nextOffset, receivedAt);
                        continue;
                    }
                    if (!this.handshake.admitProtectedClientHandshakePacket(rawData, packetOffset, parsed, level)) {
                        continue;
                    }
                } else if (!QuicPacket.decodeRawLongPayload(rawData, packetOffset, parsed)) {
                    continue;
                }

                this.peerPacketProcessed = true;
                if (parsed.packetType == QuicPacket.TYPE_INITIAL) {
                    this.handshake.processClientInitialResponse(parsed);
                    if (this.handshake.hasHandshakeKeys()) {
                        QuicDeferredHandshakePackets.Packet deferred;
                        while ((deferred = this.deferredHandshakePackets.poll()) != null) {
                            processLongHeaderResponse(deferred.getBytes(), remoteAddr, deferred.getReceivedAt());
                        }
                    }
                } else {
                    this.handshake.processClientHandshakeResponse(parsed);
                }
                if (this.connAsync == null && this.handshake.canUseApplicationData() && !this.pendingFuture.isDone()) {
                    initializeConnection();
                }
            }
        } catch (Exception e) {
            logger.error("QUIC client handshake error: " + e.getMessage(), e);
            this.handshake.reportHandshakeFailure(e);
            this.pendingFuture.failed(e);
        }
    }

    /**
     * Handles an incoming Retry packet (RFC 9000 §17.2.5, RFC 9001 §5.8). The integrity tag is
     * validated inside {@link QuicAsyncChannelHandshake#processRetry}; on success the handshake
     * re-derives Initial keys and retransmits the Initial with the attached Retry Token.
     */
    private void processRetry(byte[] rawData) {
        QuicRetryPacket retry = QuicRetryPacket.decode(rawData, 0, rawData.length);
        if (retry == null) {
            logger.warn("[QUIC] malformed Retry packet, discarded");
            return;
        }

        try {
            if (this.handshake.processRetry(retry, rawData)) {
                this.peerPacketProcessed = true;
                this.deferredHandshakePackets.reset();
            }
        } catch (Exception e) {
            logger.error("QUIC client Retry processing failed: " + e.getMessage(), e);
            this.pendingFuture.failed(e);
        }
    }

    /**
     * Handles Version Negotiation packets received from the server during the handshake phase (RFC 9000 §6).
     * Restarts once using a mutually supported version. The authenticated transport parameters
     * of the new handshake must confirm this choice before the connection is established.
     */
    private void processVersionNegotiation(byte[] rawData) {
        // Version negotiation must precede any accepted peer packet.
        if (this.handshake.isEstablished() || this.handshake.isAborted() || this.versionNegotiated || hasProcessedPeerPacket() ||
                // There must still be a pending connection attempt.
                this.pendingFuture == null || this.pendingFuture.isDone()) {
            return;
        }

        if (!QuicVersionNegotiation.matchesConnectionIds(rawData, this.handshake.getLocalCid(), this.handshake.getRemoteCid())) {
            return;
        }

        int[] serverVersions = QuicVersionNegotiation.readVersions(rawData);
        if (ArrayUtils.isEmpty(serverVersions)) {
            return;
        }

        for (int v : serverVersions) {
            if (v == this.originalVersion) {
                return;
            }
        }

        QuicVersion chosen = QuicVersion.fromVersion(QuicVersionInformation.selectVersion(this.originalVersion, serverVersions));
        if (chosen == null) {
            logger.warn("[QUIC-VN] no mutually supported QUIC version found in server's list");
            this.pendingFuture.failed(new IOException("QUIC Version Negotiation: no mutually supported version"));
            return;
        }

        QuicSoConfig quicConfig = quicSoConfig();
        logger.info("[QUIC-VN] negotiating from 0x" + String.format("%08x", this.originalVersion) + " to 0x" + String.format("%08x", chosen.getVersion()));

        // Re-create a fresh handshake handler with the chosen version and re-send Initial
        // The existing receive loop continues and will process the new handshake responses.
        this.versionNegotiated = true;
        this.deferredHandshakePackets.reset();
        this.handshake.stopRecovery();
        this.handshake.destroyApplicationKeys();
        this.handshake = new QuicAsyncChannelHandshake(//
                true, quicConfig, this.endpoint, chosen, this.channel, this.remoteAddress, this.context.getConfig().isPrintLog());

        try {
            this.handshake.initTlsEngine(this.originalVersion);
            this.handshake.initiateClientHandshake(this.remoteAddress);
            this.handshake.startRecovery(this.context, this.pendingFuture::failed);
        } catch (Exception e) {
            logger.error("[QUIC-VN] failed to re-initiate handshake after version negotiation: " + e.getMessage(), e);
            this.pendingFuture.failed(e);
        }
    }

    /** Creates the application packet handler after TLS completion, including before handshake confirmation. */
    private void initializeConnection() {
        this.deferredHandshakePackets.close();
        QuicSoConfig quicConfig = quicSoConfig();
        SocketAddress localAddr;
        try {
            localAddr = this.transport.getLocalAddress();
        } catch (IOException e) {
            this.pendingFuture.failed(e);
            return;
        }

        QuicInitConfigData initData = this.handshake.buildInitConfigData(localAddr, this.remoteAddress);

        // RFC 9000 §7.3 / §18.2 receive-side validation: if the server's transport parameters
        // violated a MUST-level constraint, fail the connection with the recorded QUIC error code.
        long tpError = this.handshake.getPeerTransportParamError();
        if (tpError != 0) {
            String reason = this.handshake.getPeerTransportParamErrorReason();
            logger.warn("[QUIC] server transport parameter violation (0x" + Long.toHexString(tpError) + "): " + reason);
            this.pendingFuture.failed(new IOException("QUIC transport parameter error 0x" + Long.toHexString(tpError) + ": " + reason));
            return;
        }

        try {
            // Create QuicChannelAsync (client mode: listen=null)
            attachConnection(this.handshake, new QuicChannelAsync(//
                    initData, this.channel, quicConfig, this.context, this.pendingInitializer, null, this.handshake), this.pendingFuture);
            this.connAsync.setClientBootstrap(this);

            // Create QuicChannel (sets back-reference) and initialize pipeline
            this.connAsync.reserveEarlyStream();
            QuicChannel userChannel = new QuicChannel(this.connAsync);
            this.connAsync.getContext().initChannel(userChannel, true);
            userChannel.publishHandshakeComplete();
            this.connAsync.startRecovery();
            this.connAsync.publishEarlyWrite();
            if (this.endpoint.sslConfig != null) {
                this.connAsync.offerLocalConnectionId();
            }

            if (this.handshake.isEstablished()) {
                this.pendingFuture.completed(userChannel);
            }
        } catch (Throwable e) {
            if (this.handshake.isSslEnabled() && !this.pendingFuture.isDone()) {
                // Failing connect closes the client socket and retires the packet protection keys.
                try {
                    if (e instanceof QuicException transportError) {
                        this.handshake.sendTransportClose(transportError.getErrorCode(), QuicException.triggeringFrame(transportError));
                    } else {
                        this.handshake.sendTransportClose(QuicErrorCode.INTERNAL_ERROR, 0);
                    }
                } catch (Exception closeFailure) {
                    e.addSuppressed(closeFailure);
                }
            }

            logger.error("Failed to create QUIC connection: " + e.getMessage(), e);
            this.pendingFuture.failed(e);
        }
    }

    UdpTransport openMigrationTransport(InetSocketAddress remote, SocketAddress preferred) throws IOException {
        InetSocketAddress bindAddress;
        try {
            bindAddress = migrationBindAddress(remote);
        } catch (IOException originalRouteFailure) {
            if (preferred == null) {
                throw originalRouteFailure;
            }

            try {
                bindAddress = migrationBindAddress(preferred);
            } catch (IOException preferredRouteFailure) {
                originalRouteFailure.addSuppressed(preferredRouteFailure);
                throw originalRouteFailure;
            }
        }

        UdpTransport candidate = UdpTransport.open(this.context, this.endpoint.maxUdpPayloadSize, this);
        try {
            UdpSoConfigUtils.configSocket(quicSoConfig(), candidate.getChannel());
            QuicProvider.configureDatagramChannel(candidate, quicSoConfig());
            candidate.bind(bindAddress);
            return candidate;
        } catch (IOException | RuntimeException | Error failure) {
            IOUtils.closeQuietly(candidate);
            throw failure;
        }
    }

    private static InetSocketAddress migrationBindAddress(SocketAddress destination) throws IOException {
        // UDP connect selects the route without sending. Both probes then share a bound source.
        try (DatagramChannel route = DatagramChannel.open()) {
            route.connect(destination);
            InetSocketAddress local = (InetSocketAddress) route.getLocalAddress();
            return new InetSocketAddress(local.getAddress(), 0);
        }
    }

    void receiveMigrationPackets(UdpTransport transport) {
        transport.startReceiveLoop((remote, packet) -> {
            onQuicDatagram(transport.getChannel(), remote, packet);
        }, () -> {
            return !transport.isOpen();
        }, () -> {
            //
        }, failure -> {
            logger.debug("QUIC migration socket receive error: " + failure.getMessage());
        });
    }

    /**
     * Dispatches decrypted 1-RTT data to the protocol-processing pipeline of the established connection.
     */
    private void dispatchAppData(DatagramChannel socket, byte[] rawData, SocketAddress remoteAddr, long receivedAt) {
        QuicPeerPath path = this.connAsync.clientReceivePath(socket, remoteAddr);
        if (path == null) {
            return;
        }

        try {
            QuicPacket.ParsedPacket parsed;
            if (this.endpoint.sslConfig != null) {
                parsed = this.connAsync.getCidManager().acceptsShortHeader(rawData) ? this.handshake.decrypt1RttPacket(rawData, 0, rawData.length) : null;
            } else {
                parsed = QuicPacket.parseRawShortHeader(rawData, this.endpoint.cidLength);
            }

            if (parsed == null || parsed.payload == null) {
                // RFC 9000 §10.3.1: if decryption fails, check whether the trailing 16 bytes
                // match a peer Stateless Reset Token and, if so, enter the draining period.
                receiveStatelessReset(remoteAddr, rawData);
                return;
            }

            if (this.endpoint.sslConfig != null && !this.connAsync.getAckTracker().admit(parsed.packetNumber)) {
                return;
            }

            this.handshake.updateMaxAppPacketNumber(parsed.packetNumber);

            // Dispatch individual QUIC frames to streams, datagrams, and control handlers
            this.connAsync.dispatchReceivedFrames(parsed.packetNumber, parsed.payload, parsed.dcid, path, receivedAt);
            this.connAsync.probePreferredAddress();
            if (!this.pendingFuture.isDone()) {
                if (this.connAsync.isClosed()) {
                    this.pendingFuture.failed(new SoCloseException("QUIC connection closed before confirmation"));
                } else if (this.handshake.isEstablished()) {
                    this.pendingFuture.completed(this.connAsync.applicationChannel());
                }
            }
        } catch (Exception e) {
            logger.error("Failed to dispatch 1-RTT data: " + e.getMessage(), e);
            long errorCode = e instanceof QuicException ? ((QuicException) e).getErrorCode() : QuicErrorCode.INTERNAL_ERROR;
            QuicException qe = new QuicException(errorCode, "Failed to dispatch 1-RTT data: " + e.getMessage(), e);
            if (!this.handshake.isSslEnabled()) {
                this.connAsync.notifyAllChannelsException(qe);
            }

            this.connAsync.closeWithError(errorCode, QuicException.triggeringFrame(e), "Failed to dispatch 1-RTT data: " + e.getMessage(), null);
            if (!this.pendingFuture.isDone()) {
                this.pendingFuture.failed(qe);
            }
        }
    }
}