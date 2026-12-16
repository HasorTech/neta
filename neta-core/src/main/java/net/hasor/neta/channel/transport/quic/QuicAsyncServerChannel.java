/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.io.IOException;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.*;
import net.hasor.cobble.ArrayUtils;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.quic.QuicAsyncChannelHandshake.TerminalRoute;
import net.hasor.neta.channel.transport.quic.QuicServerRoutes.CidKey;
import net.hasor.neta.channel.transport.quic.crypto.QuicCrypto;
import net.hasor.neta.channel.transport.quic.tls.QuicResumptionCache;
import net.hasor.neta.channel.transport.quic.tls.QuicTlsCredentials;
import net.hasor.neta.channel.transport.quic.tls.QuicTlsEngine;
import net.hasor.neta.channel.transport.udp.UdpAsyncServerChannel;
import net.hasor.neta.channel.transport.udp.UdpSoConfigUtils;

/**
 * Server-side QUIC dispatcher built on top of a UDP listening channel; it is not a single QUIC
 * connection by itself.
 * <p>
 * It replaces the ordinary UDP receive loop with QUIC-aware processing, including parsing
 * coalesced packets, validating tokens, managing in-progress handshakes, looking up established
 * connections by CID, and promoting them to {@link QuicChannelAsync} plus the public
 * {@link QuicChannel} facade once the handshake completes.
 * <pre>
 *   Inbound UDP datagram
 *      +--> Parse one or more QUIC packets
 *      +--> Route by DCID
 *         +--> Established connection -> QuicChannelAsync
 *         +--> Handshake in progress  -> QuicAsyncChannelHandshake
 *         +--> New Initial            -> token/retry + new handshake
 * </pre>
 * <p>
 * @author 赵永春 (zyc@hasor.net)
 */
class QuicAsyncServerChannel extends UdpAsyncServerChannel {
    private final        QuicProvider.EndpointSettings     endpoint;
    private volatile     QuicTlsCredentials                credentials;
    private final        QuicResumptionCache               resumptionCache;
    private static final int                               MAX_PENDING_HANDSHAKES = 256;
    private static final Logger                            logger                 = Logger.getLogger(QuicAsyncServerChannel.class);
    private static final SecureRandom                      RESET_RANDOM           = new SecureRandom();
    private final        QuicStatelessResetTokens          resetTokens;
    private final        QuicStatelessServerResponses      statelessResponses;
    //
    private final        QuicServerRoutes                  routes;
    private final        QuicResetRoutes<QuicChannelAsync> resetRoutes            = new QuicResetRoutes<>();
    private final        QuicRetryTokens                   retryTokens;
    private volatile     boolean                           closing;

    // ── Bind override ──────────────────────────────────────────────────

    protected QuicAsyncServerChannel(long channelId, DatagramChannel channel, SoContext context, SocketAddress listenAddr, QuicSoConfig soConfig) throws IOException {
        this(channelId, channel, context, listenAddr, soConfig, MAX_PENDING_HANDSHAKES);
    }

    QuicAsyncServerChannel(long channelId, DatagramChannel channel, SoContext context, SocketAddress listenAddr, QuicSoConfig soConfig, int pendingHandshakeLimit) throws IOException {
        super(channelId, channel, context, listenAddr, soConfig);
        this.endpoint = QuicProvider.configureDatagramChannel(this.transport, soConfig);
        int length = this.endpoint.cidLength;
        this.resetTokens = new QuicStatelessResetTokens(this.endpoint.sslConfig != null, length, RESET_RANDOM);
        this.routes = new QuicServerRoutes(this.context, this::isOpen, this.resetTokens, pendingHandshakeLimit);
        this.resumptionCache = new QuicResumptionCache(256, soConfig.ticketClock);
        QuicRetryTokens retry = null;
        try {
            retry = new QuicRetryTokens();
            this.retryTokens = retry;
            this.statelessResponses = new QuicStatelessServerResponses(this.transport, this.routes, this.resetTokens, retry, RESET_RANDOM, this.endpoint.cidLength, () -> this.context.getConfig().isPrintLog());
        } finally {
            if (retry == null) {
                this.resetTokens.close();
            }
        }
    }

    QuicResetRoutes<QuicChannelAsync> resetRoutes() {
        return this.resetRoutes;
    }

    byte[] advanceToLastConnectionId() {
        return this.resetTokens.advanceToLastConnectionId();
    }

    boolean hasHandshakeRoutes() {
        return this.routes.hasHandshakeRoutes();
    }

    boolean hasTerminalRoutes() {
        return this.routes.hasTerminalRoutes();
    }

    boolean hasConnectionRoutes() {
        return this.routes.hasConnectionRoutes();
    }

    int cachedTicketCount() {
        return this.resumptionCache.size();
    }

    @Override
    public boolean isOpen() {
        return !this.closing && super.isOpen();
    }

    @Override
    public void close() throws IOException {
        // Reject new routes before detaching owners. A recovery task can still be sending
        // under its connection lock, so the shared UDP socket must outlive those owners.
        QuicServerRoutes.Detached detached;
        synchronized (this.routes) {
            if (this.closing) {
                return;
            }
            this.closing = true;
            this.credentials = null;
            detached = this.routes.detach();
        }

        Throwable failure = null;
        for (Future<?> expiry : detached.expiries) {
            failure = closeOwner(() -> expiry.cancel(false), failure);
        }

        for (QuicAsyncChannelHandshake handshake : detached.handshakes) {
            failure = closeOwner(handshake::stopRecovery, failure);
            failure = closeOwner(handshake::destroyApplicationKeys, failure);
        }

        for (QuicChannelAsync connection : detached.connections) {
            failure = closeOwner(connection::close, failure);
            failure = closeOwner(connection::discardTerminalRoute, failure);
        }

        failure = closeOwner(super::close, failure);
        failure = closeOwner(this.retryTokens::close, failure);
        failure = closeOwner(this.resetRoutes::close, failure);
        failure = closeOwner(this.resetTokens::close, failure);
        failure = closeOwner(this.resumptionCache::close, failure);

        if (failure instanceof IOException) {
            throw (IOException) failure;
        }
        if (failure instanceof RuntimeException) {
            throw (RuntimeException) failure;
        }
        if (failure instanceof Error) {
            throw (Error) failure;
        }
        if (failure != null) {
            throw new IOException("QUIC listener cleanup failed", failure);
        }
    }

    private static Throwable closeOwner(CleanupAction action, Throwable previous) {
        try {
            action.close();
        } catch (Throwable failure) {
            if (previous == null) {
                return failure;
            }
            if (previous != failure) {
                previous.addSuppressed(failure);
            }
        }
        return previous;
    }

    private interface CleanupAction {
        void close() throws Exception;
    }

    boolean registerHandshake(QuicAsyncChannelHandshake handshake, byte[] initialCid) {
        return this.routes.registerHandshake(handshake, initialCid);
    }

    byte[] addressTokenFrame(SocketAddress target, QuicVersion version) throws GeneralSecurityException {
        byte[] token = this.retryTokens.issueAddressToken(target, version.getVersion());
        byte[] length = QuicVarInt.encode(token.length);
        return ByteBuffer//
                .allocate(1 + length.length + token.length)//
                .put((byte) QuicFrameType.NEW_TOKEN)//
                .put(length)//
                .put(token) //
                .array();
    }

    void discardHandshake(QuicAsyncChannelHandshake handshake) {
        discardHandshake(handshake, handshake.terminalRoute());
    }

    void discardHandshake(QuicAsyncChannelHandshake handshake, TerminalRoute terminal) {
        this.routes.discardHandshake(handshake, terminal);
        handshake.stopRecovery();
        handshake.destroyApplicationKeys();
    }

    // ── QUIC datagram processing ───────────────────────────────────────

    byte[] computeStatelessResetToken(byte[] cid) {
        return this.resetTokens.compute(cid);
    }

    private QuicSoConfig quicSoConfig() {
        return (QuicSoConfig) this.soConfig;
    }

    @Override
    public NetListen bind(ProtoInitializer initializer) throws IOException {
        // Configure socket options.
        UdpSoConfigUtils.configListen(this.soConfig, this.transport.getChannel());

        // Create a QuicListen instead of the default UdpNetListen.
        QuicListen listen = new QuicListen(this.channelId, this.listenAddr, this, initializer, this.context, quicSoConfig());

        // Initialize the listening channel.
        boolean published = false;
        try {
            if (quicSoConfig().getTicketPolicy() == null) {
                throw new IOException("QUIC server bind requires an explicit ticketPolicy");
            }

            QuicTlsEngine.checkSslConfig(this.endpoint.sslConfig);

            QuicTlsCredentials loaded = QuicTlsCredentials.load(this.endpoint.sslConfig);
            this.context.initChannel(listen, false);
            SocketAddress localAddr = this.bindTransport(this.endpoint.sslConfig != null);

            synchronized (this.routes) {
                if (!isOpen()) {
                    throw new IOException("QUIC listener closed during bind");
                }
                this.credentials = loaded;
                published = true;
            }

            String security = this.endpoint.sslConfig == null ? "security=plaintext" : "security=TLSv1.3, provider=Neta QUIC TLS, configured ALPN=" + Arrays.toString(this.endpoint.sslConfig.getAppProtocol());
            logger.info("[QUIC] listener ready, local=" + localAddr + ", transport=UDP, QUIC versions=[v1, v2], " + security);
            startReceiveLoop(listen);
            return listen;
        } catch (Throwable e) {
            if (published) {
                this.credentials = null;
            }

            SoBindException ee = e instanceof SoBindException ? (SoBindException) e : new SoBindException(e.getMessage(), e);
            this.context.notifyBindChannelException(this.channelId, ee);
            throw ee;
        }
    }

    private void startReceiveLoop(QuicListen listen) {
        this.transport.startAddressedReceiveLoop(//
                (localAddr, remoteAddr, data) -> this.onQuicDatagram(listen, localAddr, remoteAddr, data), //
                listen::isClose,// Exit when the listen handle closes, consistent with UdpAsyncServerChannel.
                () -> {
                    if (this.context.getConfig().isPrintLog()) {
                        logger.info("[QUIC] ch=" + this.channelId + " receive loop closed");
                    }
                    this.context.notifyChannelClose(this.channelId, false);
                }, (e) -> {
                    if (this.closing) {
                        return;
                    }
                    SoRcvException err = new SoRcvException(e.getMessage(), e);
                    this.context.notifyRcvChannelException(this.channelId, false, err);
                });
    }

    /**
     * Processes an inbound UDP datagram.
     */
    void onQuicDatagram(QuicListen listen, SocketAddress localAddr, SocketAddress remoteAddr, ByteBuffer data) throws IOException {
        if (!isOpen() || data.remaining() < 1) {
            return;
        }

        long receivedAt = System.nanoTime();
        byte[] rawData = new byte[data.remaining()];
        data.get(rawData);
        var trace = quicSoConfig().handshakeTrace;
        if (trace != null) {
            trace.accept(remoteAddr, "UDP received bytes=" + rawData.length + " hash=" + Arrays.hashCode(rawData));
        }

        boolean longHeader = QuicPacket.isLongHeader(rawData);
        if (longHeader) {
            if (receiveStatelessReset(remoteAddr, rawData)) {
                return;
            }

            QuicAsyncChannelHandshake credited = creditLongHeaderDatagram(localAddr, remoteAddr, rawData);
            processLongHeaderPacket(listen, localAddr, remoteAddr, rawData, credited, receivedAt);
        } else {
            processShortHeaderPacket(localAddr, remoteAddr, rawData, receivedAt);
        }
    }

    private QuicAsyncChannelHandshake creditLongHeaderDatagram(SocketAddress local, SocketAddress remote, byte[] data) {
        if (data.length < 6) {
            return null;
        }

        int length = data[5] & 0xff;
        if (length > 20 || length > data.length - 6) {
            return null;
        }

        CidKey key = new CidKey(Arrays.copyOfRange(data, 6, 6 + length));
        QuicAsyncChannelHandshake handshake = this.routes.findHandshake(key);
        if (handshake != null && handshake.isHandshakePath(local, remote)) {
            // RFC 9000 8.1 includes attributed datagrams whose packets are all discarded.
            handshake.recordReceivedDatagram(data.length);
            return handshake;
        }

        QuicChannelAsync connection = this.routes.findConnection(key);
        if (connection != null) {
            synchronized (connection) {
                if (local.equals(connection.getLocalAddress()) && remote.equals(connection.getRemoteAddress())) {
                    connection.getPathValidator().recordIncoming(data.length);
                }
            }
        }
        return null;
    }

    /**
     * Processes a Long Header packet such as Initial or Handshake; also supports coalesced packets
     * defined by RFC 9000 §12.2.
     */
    private void processLongHeaderPacket(QuicListen listen, SocketAddress localAddr, SocketAddress remoteAddr, byte[] rawData, QuicAsyncChannelHandshake creditedHandshake, long receivedAt) throws IOException {
        int datagramOffset = 0;
        int datagramLength = rawData.length;
        Set<QuicAsyncChannelHandshake> credited = new HashSet<>();
        if (creditedHandshake != null) {
            credited.add(creditedHandshake);
        }

        byte[] datagramDcid = null;
        CidKey datagramKey = null;
        boolean connectionCredited = false;
        boolean routeChecked = false;

        // Iterate over coalesced QUIC packets inside the same UDP datagram.
        while (datagramOffset < datagramLength) {
            if (datagramOffset > 0 && !QuicPacket.isLongHeader(rawData[datagramOffset])) {
                // The final short-header packet consumes the remainder of the datagram.
                // It may become readable only after processing the preceding Handshake packet.
                int cidStart = datagramOffset + 1;
                int cidLength = this.endpoint.cidLength;
                if (this.endpoint.sslConfig == null || datagramDcid.length != cidLength || cidLength > datagramLength - cidStart || !Arrays.equals(datagramDcid, 0, cidLength, rawData, cidStart, cidStart + cidLength)) {
                    return;
                }

                TerminalRoute terminal = this.routes.findTerminal(datagramKey);
                if (terminal != null) {
                    respondToTerminalShortHeader(terminal, localAddr, remoteAddr, rawData[datagramOffset], datagramLength - datagramOffset);
                    return;
                }

                QuicChannelAsync conn = this.routes.findConnection(datagramKey);
                if (conn != null) {
                    int bytesToCredit = connectionCredited ? 0 : datagramLength;
                    dispatchAppData(conn, Arrays.copyOfRange(rawData, datagramOffset, datagramLength), localAddr, remoteAddr, bytesToCredit, receivedAt);
                }
                return;
            }

            QuicPacket.ParsedPacket parsed = QuicPacket.parseLongHeaderInDatagram(rawData, datagramOffset, datagramLength - datagramOffset);
            if (parsed == null) {
                break; // The remaining data cannot be parsed; stop processing.
            }

            parsed.receivedAt = receivedAt;
            // Advance the offset past the current QUIC packet for the next iteration.
            // Note: parsed.headerLength is an absolute position within rawData and already includes datagramOffset.
            // Therefore nextOffset = parsed.headerLength + parsed.payloadLength; do not add datagramOffset again.
            int nextOffset = parsed.headerLength + parsed.payloadLength;
            if (datagramDcid == null) {
                datagramDcid = parsed.dcid;
                datagramKey = new CidKey(datagramDcid);
                QuicChannelAsync existing = this.routes.findConnection(datagramKey);
                connectionCredited = creditedHandshake == null && existing != null && localAddr.equals(existing.getLocalAddress()) && remoteAddr.equals(existing.getRemoteAddress());
            }

            if (parsed.discardLongHeader || !Arrays.equals(datagramDcid, parsed.dcid)) {
                datagramOffset = nextOffset;
                continue;
            }

            if (this.endpoint.sslConfig != null && parsed.packetType == QuicPacket.TYPE_INITIAL && rawData.length < 1200) {
                datagramOffset = nextOffset;
                continue;
            }

            if (!routeChecked) {
                TerminalRoute terminal = this.routes.findTerminal(datagramKey);
                if (terminal != null) {
                    if (terminal.version != parsed.version) {
                        datagramOffset = nextOffset;
                        continue;
                    }

                    if (terminal.response != null && (parsed.packetType != QuicPacket.TYPE_INITIAL || datagramLength >= 1200)) {
                        terminal.response.reply(this.transport.getChannel(), localAddr, remoteAddr, nextOffset - datagramOffset);
                    }
                    datagramOffset = nextOffset;
                    continue;
                }

                QuicChannelAsync existing = this.routes.findConnection(datagramKey);
                if (existing != null) {
                    if (parsed.version != existing.getHandshake().getQuicVersion().getVersion()) {
                        datagramOffset = nextOffset;
                        continue;
                    }

                    if (existing.handleTerminalDatagram(localAddr, remoteAddr, nextOffset - datagramOffset)) {
                        datagramOffset = nextOffset;
                        continue;
                    }
                }
                routeChecked = true;
            }

            if (this.context.getConfig().isPrintLog()) {
                logger.info("[QUIC] rcv type=" + parsed.packetType + " hdrLen=" + parsed.headerLength + " payLen=" + parsed.payloadLength + " from " + remoteAddr);
            }

            // Version negotiation (RFC 9000 §6).
            if (parsed.version == 0) {
                datagramOffset = nextOffset;
                continue;
            }

            if (parsed.version != 0 && QuicVersion.fromVersion(parsed.version) == null) {
                if (creditedHandshake != null || this.routes.findConnection(datagramKey) != null) {
                    return;
                }
                if (this.endpoint.sslConfig != null && rawData.length < 1200) {
                    return;
                }

                this.statelessResponses.sendVersionNegotiation(localAddr, remoteAddr, parsed.dcid, parsed.scid);
                return;
            }

            // 1. Check whether the DCID matches an established connection.
            QuicChannelAsync established = this.routes.findConnection(datagramKey);
            if (established != null) {
                if (parsed.packetType == QuicPacket.TYPE_0RTT && established.getHandshake().isHandshakePath(localAddr, remoteAddr)) {
                    try {
                        if (established.getHandshake().decryptEarlyPacket(rawData, datagramOffset, parsed)) {
                            dispatchEarlyPacket(established, parsed, localAddr, remoteAddr);
                        }
                    } catch (QuicException error) {
                        established.closeWithError(error.getErrorCode(), error.getMessage(), null);
                    }
                }
                datagramOffset = nextOffset;
                continue;
            }

            // 2. Check whether the DCID matches an in-progress handshake.
            QuicAsyncChannelHandshake handshake = this.routes.findHandshake(datagramKey);

            // 3. New connection, represented by an Initial packet carrying an unknown DCID.
            boolean newHandshake = handshake == null;
            if (newHandshake) {
                if (parsed.packetType != QuicPacket.TYPE_INITIAL) {
                    datagramOffset = nextOffset;
                    continue;
                }

                if (!this.routes.hasHandshakeCapacity() || !acceptChannel(listen, localAddr, remoteAddr)) {
                    return;
                }

                byte[] originalCid = null;
                boolean addressValidated = false;
                if (ArrayUtils.isNotEmpty(parsed.token)) {
                    try {
                        if (this.endpoint.sslConfig != null && QuicRetryTokens.isAddressToken(parsed.token)) {
                            addressValidated = this.retryTokens.validatesAddressToken(parsed.token, remoteAddr, parsed.version);
                        } else {
                            QuicRetryTokens.Validation validation = this.retryTokens.validate(parsed.token, remoteAddr, parsed.version, parsed.dcid, parsed.scid);
                            if (!validation.recognized) {
                                // Erratum 7861: unreadable foreign tokens do not authorize INVALID_TOKEN.
                                this.statelessResponses.sendRetry(localAddr, remoteAddr, parsed.dcid, parsed.scid, QuicVersion.fromVersion(parsed.version));
                                return;
                            }

                            originalCid = validation.originalCid;
                            if (originalCid == null) {
                                rejectInvalidRetryToken(rawData, datagramOffset, parsed, localAddr, remoteAddr);
                                return;
                            }
                        }
                    } catch (Exception e) {
                        logger.warn("QUIC Retry token validation failed: " + e.getMessage());
                        return;
                    }
                }

                QuicSoConfig quicConfig = quicSoConfig();
                handshake = new QuicAsyncChannelHandshake(false, quicConfig, this.endpoint, QuicVersion.fromVersion(parsed.version), this.transport.getChannel(), remoteAddr, this.context.getConfig().isPrintLog());
                handshake.setLocalSourceAddress(localAddr);
                try {
                    if (originalCid != null) {
                        handshake.restoreServerRetry(originalCid, parsed.dcid);
                    } else if (addressValidated) {
                        handshake.validatePeerAddress();
                    }
                    handshake.deriveInitialKeys(parsed.dcid);
                } catch (Exception e) {
                    discardHandshake(handshake);
                    logger.error("Failed to derive QUIC Initial keys", e);
                    return;
                }
            }

            // Handshake peers must keep a stable address. Do not transfer another path's credit.
            if (!handshake.isHandshakePath(localAddr, remoteAddr) || !handshake.acceptsServerHandshakePacket(parsed)) {
                datagramOffset = nextOffset;
                continue;
            }

            if (credited.add(handshake)) {
                handshake.recordReceivedDatagram(rawData.length);
            }

            // 4. Dispatch to handshake processing.
            try {
                if (parsed.packetType == QuicPacket.TYPE_0RTT) {
                    handshake.deferEarlyPacket(rawData, datagramOffset, parsed);
                    datagramOffset = nextOffset;
                    continue;
                }

                if (parsed.packetType == QuicPacket.TYPE_INITIAL) {
                    if (!decodeInitial(handshake, rawData, datagramOffset, parsed)) {
                        if (newHandshake) {
                            discardHandshake(handshake);
                        }
                        datagramOffset = nextOffset;
                        continue;
                    }
                    if (newHandshake) {
                        QuicTlsCredentials identity = this.credentials;
                        if (this.endpoint.sslConfig != null && identity == null) {
                            discardHandshake(handshake);
                            return;
                        }

                        handshake.initTlsEngine(0, identity, this.resumptionCache);
                        if (handshake.isSslEnabled()) {
                            QuicTlsTicketPolicy.configure(handshake.getTlsEngine(), quicSoConfig().getTicketPolicy(), remoteAddr);
                        }

                        if (!registerHandshake(handshake, parsed.dcid)) {
                            discardHandshake(handshake);
                            return;
                        }

                        QuicAsyncChannelHandshake active = handshake;
                        handshake.startRecovery(this.context, failure -> {
                            discardHandshake(active);
                            logger.warn("QUIC handshake recovery stopped: " + failure.getMessage());
                        });
                    }

                    if (handshake.processServerInitial(parsed, remoteAddr) && handshake.isEstablished()) {
                        promoteToConnection(handshake, localAddr, remoteAddr, listen);
                    }
                } else if (parsed.packetType == QuicPacket.TYPE_HANDSHAKE) {
                    processHandshake(handshake, rawData, datagramOffset, parsed, remoteAddr, localAddr, listen);
                }
            } catch (Exception e) {
                handshake.reportHandshakeFailure(e);
                discardHandshake(handshake);
                logger.error("QUIC handshake processing error: " + e.getMessage(), e);
            }

            datagramOffset = nextOffset;
        }
    }

    /* Decrypts and processes an Initial packet. datagramOffset indicates the start position of this packet within rawData and is used for AAD computation in coalesced-packet scenarios. */
    private boolean decodeInitial(QuicAsyncChannelHandshake handshake, byte[] rawData, int datagramOffset, QuicPacket.ParsedPacket parsed) throws Exception {
        if (this.endpoint.sslConfig != null) {
            if (this.context.getConfig().isPrintLog()) {
                logger.info("[QUIC] decrypt Initial: hdrLen=" + parsed.headerLength + " payLen=" + parsed.payloadLength);
            }

            if (!handshake.decryptLongHeaderPacket(rawData, datagramOffset, parsed, QuicAsyncChannelHandshake.LEVEL_INITIAL)) {
                return false;
            } else {
                return handshake.admitHandshakePacket(QuicAsyncChannelHandshake.LEVEL_INITIAL, parsed.packetNumber);
            }
        } else {
            return QuicPacket.decodeRawLongPayload(rawData, datagramOffset, parsed);
        }
    }

    // ── Helpers ─────────────────────────────────────────────────────────

    /**
     * Decrypts and processes a Handshake packet, such as the client's Finished; if ESTABLISHED has
     * been reached, continue promoting it to a full connection.
     */
    private void processHandshake(QuicAsyncChannelHandshake handshake, byte[] rawData, int datagramOffset,//
            QuicPacket.ParsedPacket parsed, SocketAddress remoteAddr, SocketAddress localAddr, QuicListen listen) throws Exception {
        var trace = quicSoConfig().handshakeTrace;
        // Decrypt.
        if (this.endpoint.sslConfig != null) {
            if (this.context.getConfig().isPrintLog()) {
                logger.info("[QUIC] decrypt Handshake: hdrLen=" + parsed.headerLength + " payLen=" + parsed.payloadLength + " from " + remoteAddr);
            }

            if (!handshake.decryptLongHeaderPacket(rawData, datagramOffset, parsed, QuicAsyncChannelHandshake.LEVEL_HANDSHAKE)) {
                if (trace != null)
                    trace.accept(remoteAddr, "Handshake decryption failed");
                logger.error("Failed to decrypt Handshake packet from " + remoteAddr + " (datagramOffset=" + datagramOffset + ")");
                return;
            }

            if (!handshake.admitHandshakePacket(QuicAsyncChannelHandshake.LEVEL_HANDSHAKE, parsed.packetNumber)) {
                return;
            }
        } else if (!QuicPacket.decodeRawLongPayload(rawData, datagramOffset, parsed)) {
            return;
        }

        if (trace != null) {
            trace.accept(remoteAddr, "admitted Handshake pn=" + parsed.packetNumber + " packetOffset=" + datagramOffset);
        }

        boolean established;
        try {
            established = handshake.processServerHandshake(parsed, remoteAddr);
        } catch (Exception failure) {
            if (trace != null)
                trace.accept(remoteAddr, "Handshake processing failed: " + failure);
            throw failure;
        }

        if (!established) {
            if (handshake.isAborted()) {
                // The client actively sent CONNECTION_CLOSE, so stale handshake entries must be removed immediately.
                discardHandshake(handshake);
                if (this.context.getConfig().isPrintLog()) {
                    logger.info("[QUIC] handshake aborted (CONNECTION_CLOSE), remote=" + remoteAddr);
                }
            }
            return;
        }

        if (trace != null) {
            trace.accept(remoteAddr, "promoting connection");
        }

        // Promote to a full connection.
        if (handshake.isEstablished()) {
            promoteToConnection(handshake, localAddr, remoteAddr, listen);
        }
    }

    /**
     * Creates {@link QuicChannelAsync} and {@link QuicChannel} from a completed handshake and
     * migrates it from the handshake map to the connection map.
     */
    private void promoteToConnection(QuicAsyncChannelHandshake handshake,//
            SocketAddress localAddr, SocketAddress remoteAddr, QuicListen listen) {
        // Build negotiated configuration data.
        QuicInitConfigData initData = handshake.buildInitConfigData(localAddr, remoteAddr);

        // RFC 9000 §7.3 / §18.2: if the peer's transport parameters violated a MUST-level constraint,
        // the handshake records the offending QUIC error code. Refuse promotion rather than serve a
        // connection whose negotiated state is invalid.
        long tpError = handshake.getPeerTransportParamError();
        if (tpError != 0) {
            logger.warn("[QUIC] transport parameter violation " //
                    + "(0x" + Long.toHexString(tpError) + "): " + handshake.getPeerTransportParamErrorReason() + "; " //
                    + "rejecting connection from " + remoteAddr);
            discardHandshake(handshake);
            return;
        }

        QuicSoConfig quicConfig = quicSoConfig();

        try {
            // Create QuicChannelAsync.
            QuicChannelAsync connAsync = new QuicChannelAsync(//
                    initData, this.transport.getChannel(), quicConfig,//
                    this.context, listen.getInitializer(), listen,//
                    handshake);

            // Create QuicChannel (which sets the back-reference) and initialize the pipeline.
            QuicChannel quicChannel;
            try {
                quicChannel = new QuicChannel(connAsync);
            } catch (Throwable failure) {
                // The initializer can already have submitted work against the shared UDP socket.
                abortPromotion(connAsync, failure);
                discardHandshake(handshake, connAsync.takeUnpublishedClosingRoute());
                logger.error("Failed to initialize QUIC connection: " + failure.getMessage(), failure);
                return;
            }

            if (!publishConnection(handshake, connAsync)) {
                connAsync.close();
                discardHandshake(handshake, connAsync.takeUnpublishedClosingRoute());
                return;
            }

            try {
                if (this.endpoint.sslConfig != null) {
                    connAsync.getCidManager().setResetRoutes(this.resetRoutes, connAsync);
                    connAsync.offerLocalConnectionId();
                }

                connAsync.startRecovery();
                QuicTicketDecision ticketDecision = QuicTicketDecision.REJECT;
                if (this.endpoint.sslConfig != null) {
                    connAsync.sendInitialAddressToken();
                    ticketDecision = handshake.getTlsEngine().decideNewSessionTicket();
                }

                // initChannel publishes onAccept. Its callbacks may write, close or change application settings.
                connAsync.getContext().initChannel(quicChannel, true);
                quicChannel.publishHandshakeComplete();
                if (this.endpoint.sslConfig != null && !quicChannel.isClose()) {
                    byte[] ticket = handshake.issueNewSessionTicket(ticketDecision);
                    if (ticket != null) {
                        connAsync.sendPostHandshakeCrypto(ticket);
                    }
                }
            } catch (Throwable failure) {
                abortPromotion(connAsync, failure);
                if (connAsync.getContext().findChannel(quicChannel.getChannelId()) == quicChannel) {
                    closeOwner(quicChannel::closeNow, failure);
                }
                throw failure;
            }

            logger.info("[QUIC] connection established, " //
                    + "cid=" + QuicCrypto.bytesToHex(handshake.getLocalCid()) + " remote=" + remoteAddr);

            for (var packet : handshake.takeEarlyPackets()) {
                dispatchEarlyPacket(connAsync, packet, localAddr, remoteAddr);
            }
        } catch (Throwable e) {
            logger.error("Failed to create QUIC connection: " + e.getMessage(), e);
            discardHandshake(handshake);
        }
    }

    private void dispatchEarlyPacket(QuicChannelAsync conn, QuicPacket.ParsedPacket packet, SocketAddress local, SocketAddress remote) {
        if (conn.isClosed() || !conn.getAckTracker().admit(packet.packetNumber)) {
            return;
        }

        var path = conn.incomingPath(this.transport.getChannel(), local, remote);
        conn.dispatchReceivedFrames(packet.packetNumber, packet.payload, packet.dcid, path, packet.receivedAt, true);
    }

    boolean publishConnection(QuicAsyncChannelHandshake handshake, QuicChannelAsync connAsync) {
        return this.routes.publishConnection(handshake, connAsync);
    }

    private static void abortPromotion(QuicChannelAsync connection, Throwable failure) {
        if (failure instanceof QuicException transportError) {
            closeOwner(() -> {
                connection.closeWithError(transportError.getErrorCode(), QuicException.triggeringFrame(transportError), "", null);
            }, failure);
        } else {
            closeOwner(() -> {
                connection.closeWithError(QuicErrorCode.INTERNAL_ERROR, "QUIC connection initialization failed", null);
            }, failure);
        }
    }

    /**
     * Processes an inbound Short Header (1-RTT) packet by first looking up the connection by DCID
     * and then dispatching the decrypted payload.
     */
    private void processShortHeaderPacket(SocketAddress localAddr, SocketAddress remoteAddr, byte[] rawData, long receivedAt) {
        int dcidLen = this.endpoint.cidLength;
        if (rawData.length < 1 + dcidLen) {
            return;
        }

        // Extract the DCID from the Short Header.
        byte[] dcid = new byte[dcidLen];
        System.arraycopy(rawData, 1, dcid, 0, dcidLen);
        CidKey key = new CidKey(dcid);

        QuicChannelAsync conn = this.routes.findConnection(key);
        if ((conn == null || conn.isClosed()) && receiveStatelessReset(remoteAddr, rawData)) {
            return;
        }

        TerminalRoute terminal = this.routes.findTerminal(key);
        if (terminal != null) {
            respondToTerminalShortHeader(terminal, localAddr, remoteAddr, rawData[0], rawData.length);
            return;
        }

        if (conn == null) {
            QuicAsyncChannelHandshake pending = this.routes.findHandshake(key);
            if (this.endpoint.sslConfig != null && pending != null) {
                // RFC 9001 §5.7 allows dropping 1-RTT until TLS completes.
                if (pending.isHandshakePath(localAddr, remoteAddr)) {
                    pending.recordReceivedDatagram(rawData.length);
                }
                return;
            }

            if (dcid.length != 0 && (rawData[0] & 0x40) != 0) {
                sendStatelessReset(localAddr, remoteAddr, dcid, rawData.length);
            }
            return;
        }

        dispatchAppData(conn, rawData, localAddr, remoteAddr, rawData.length, receivedAt);
    }

    private void respondToTerminalShortHeader(TerminalRoute terminal, SocketAddress local, SocketAddress remote, byte flags, int size) {
        if (terminal.response != null && size >= 21 && (flags & 0x40) != 0) {
            terminal.response.reply(this.transport.getChannel(), local, remote, size);
        }
    }

    private boolean receiveStatelessReset(SocketAddress remote, byte[] datagram) {
        QuicChannelAsync owner = this.resetRoutes.lookup(remote, datagram);
        if (owner == null || !owner.matchesStatelessResetToken(datagram, remote)) {
            return false;
        }

        owner.enterDrainingSilently("Stateless Reset received (RFC 9000 §10.3.1)");
        return true;
    }

    void sendStatelessReset(SocketAddress localAddr, SocketAddress remoteAddr, byte[] dcid, int triggerLength) {
        this.statelessResponses.sendReset(localAddr, remoteAddr, dcid, triggerLength);
    }

    // Token validation and Retry (RFC 9000 §8.1).

    /**
     * Detects and handles connection migration by updating the remote address, issuing a new CID,
     * and initiating PATH_CHALLENGE, see RFC 9000 §9.
     */
    private void handleConnectionMigration(QuicChannelAsync conn, QuicPeerPath path, List<Runnable> notifications) {
        SocketAddress newRemoteAddr = path.address;
        if (this.context.getConfig().isPrintLog()) {
            logger.info("[QUIC] migration detected cid=" + QuicCrypto.bytesToHex(conn.getHandshake().getLocalCid()) + " from " + conn.getRemoteAddress() + " to " + newRemoteAddr);
        }

        // Update the remote address.
        conn.usePeerPath(path, notifications);

        // Keep the credit already received on this path while it was used only for probing.
        if (!path.budget.isValidated()) {
            Runnable cancellation = path.budget.prepareMigrationStart(() -> conn.abandonPeerPath(path), true);
            if (cancellation != null) {
                notifications.add(cancellation);
            }
        }

    }

    /**
     * Decrypts a 1-RTT packet and dispatches its payload frames to the connection handler through
     * {@link QuicChannelAsync#dispatchReceivedFrames}.
     */
    private void dispatchAppData(QuicChannelAsync conn, byte[] rawData, SocketAddress localAddr, SocketAddress remoteAddr, int bytesToCredit, long receivedAt) {
        if ((rawData[0] & 0x40) != 0 && conn.handleTerminalDatagram(localAddr, remoteAddr, rawData.length)) {
            return;
        }

        try {
            QuicAsyncChannelHandshake handshake = conn.getHandshake();
            QuicPacket.ParsedPacket parsed;

            if (this.endpoint.sslConfig != null) {
                parsed = handshake.decrypt1RttPacket(rawData, 0, rawData.length);
            } else {
                parsed = QuicPacket.parseRawShortHeader(rawData, this.endpoint.cidLength);
            }

            boolean duplicate = parsed != null && parsed.payload != null && this.endpoint.sslConfig != null && !conn.getAckTracker().admit(parsed.packetNumber);
            if (parsed == null || parsed.payload == null || duplicate) {
                synchronized (conn) {
                    if (localAddr.equals(conn.getLocalAddress()) && remoteAddr.equals(conn.getRemoteAddress())) {
                        conn.getPathValidator().recordIncoming(bytesToCredit);
                    }
                }

                // RFC 9000 §10.3.1: undecryptable short-header datagram whose trailing 16 bytes
                // match a peer Stateless Reset Token causes a silent draining.
                if (!duplicate) {
                    receiveStatelessReset(remoteAddr, rawData);
                }
                return;
            }

            QuicPeerPath path;
            boolean migrated = false;
            List<Runnable> notifications = new ArrayList<>();
            try {
                synchronized (conn) {
                    if (conn.isClosed()) {
                        return;
                    }

                    path = conn.incomingPath(this.transport.getChannel(), localAddr, remoteAddr);
                    if (conn.selectsPeerPath(path, parsed.packetNumber, parsed.payload, parsed.dcid)) {
                        handleConnectionMigration(conn, path, notifications);
                        migrated = true;
                    }
                    path.budget.recordIncoming(bytesToCredit);
                }
            } finally {
                for (Runnable notification : notifications) {
                    try {
                        notification.run();
                    } catch (Throwable callbackFailure) {
                        logger.error("QUIC path validation listener threw", callbackFailure);
                    }
                }
            }

            if (migrated) {
                conn.startMigratedPathValidation(path);
            }
            handshake.updateMaxAppPacketNumber(parsed.packetNumber);

            // Dispatch individual QUIC frames to streams, datagrams, and control handlers.
            conn.dispatchReceivedFrames(parsed.packetNumber, parsed.payload, parsed.dcid, path, receivedAt);
            if (!migrated) {
                conn.probePeerPath(path, parsed.payload);
            }
        } catch (Exception e) {
            logger.error("Failed to dispatch 1-RTT data: " + e.getMessage(), e);
            long errorCode = e instanceof QuicException ? ((QuicException) e).getErrorCode() : QuicErrorCode.INTERNAL_ERROR;
            if (this.endpoint.sslConfig == null) {
                conn.notifyAllChannelsException(new QuicException(errorCode, "Failed to dispatch 1-RTT data: " + e.getMessage(), e));
            }
            conn.closeWithError(errorCode, QuicException.triggeringFrame(e), "Failed to dispatch 1-RTT data: " + e.getMessage(), null);
        }
    }

    private void rejectInvalidRetryToken(byte[] data, int offset, QuicPacket.ParsedPacket parsed, SocketAddress local, SocketAddress remote) throws Exception {
        QuicAsyncChannelHandshake rejected = new QuicAsyncChannelHandshake(false, quicSoConfig(), this.endpoint, QuicVersion.fromVersion(parsed.version), this.transport.getChannel(), remote, false);
        rejected.setLocalSourceAddress(local);
        try {
            rejected.deriveInitialKeys(parsed.dcid);
            if (this.endpoint.sslConfig != null && !rejected.decryptLongHeaderPacket(data, offset, parsed, QuicAsyncChannelHandshake.LEVEL_INITIAL)) {
                return;
            }

            rejected.recordReceivedDatagram(data.length);
            rejected.rejectInitial(parsed, QuicErrorCode.INVALID_TOKEN);
        } finally {
            rejected.stopRecovery();
        }
    }

}
