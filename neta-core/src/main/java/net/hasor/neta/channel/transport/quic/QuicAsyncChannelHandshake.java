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
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.security.SecureRandom;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import net.hasor.cobble.ArrayUtils;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.channel.transport.quic.crypto.QuicCipher;
import net.hasor.neta.channel.transport.quic.crypto.QuicCrypto;
import net.hasor.neta.channel.transport.quic.frame.QuicAckFrame;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicControlFrames;
import net.hasor.neta.channel.transport.quic.handshake.*;
import net.hasor.neta.channel.transport.quic.packet.QuicPacketNumbers;
import net.hasor.neta.channel.transport.quic.packet.QuicRetryPacket;
import net.hasor.neta.channel.transport.quic.parameter.QuicLocalTransportParameters;
import net.hasor.neta.channel.transport.quic.tls.QuicResumptionCache;
import net.hasor.neta.channel.transport.quic.tls.QuicTlsAlertException;
import net.hasor.neta.channel.transport.quic.tls.QuicTlsCredentials;
import net.hasor.neta.channel.transport.quic.tls.QuicTlsEngine;
import net.hasor.neta.codec.ssl.SslCertConfig;
import net.hasor.neta.codec.ssl.SslCertHelper;

/**
 * Shared QUIC handshake class used by both client and server.
 * <p>This class holds the pre-connection state machine, including packet number management for
 * Initial/Handshake/1-RTT, version-aware Initial key derivation, optional TLS 1.3 integration,
 * CRYPTO frame reassembly, transport parameter exchange, and the transition to post-handshake
 * {@link QuicChannelAsync} processing.
 * <p><b>The high-level flow is as follows:</b>
 * <pre>
 *   Initialize the client or server role
 *        +--> Derive Initial keys from the DCID
 *        +--> Exchange Initial packets
 *        +--> Reassemble CRYPTO data
 *        +--> Drive QuicTlsEngine when TLS is enabled
 *        +--> Derive Handshake keys
 *        +--> Derive 1-RTT keys
 *        +--> Build QuicInitConfigData
 *        +--> Transition to QuicChannelAsync / QuicChannel
 * </pre>
 * <p>The implementation also supports non-TLS mode, where CRYPTO payloads still act as handshake
 * carriers but no TLS engine is created.
 * @author 赵永春 (zyc@hasor.net)
 */
class QuicAsyncChannelHandshake {
    /** Encryption level constants exposed to external callers; they map to the internal enum. */
    static final         int                                            LEVEL_INITIAL             = 0;
    static final         int                                            LEVEL_HANDSHAKE           = 1;
    static final         int                                            LEVEL_APP                 = 2;
    private static final Logger                                         logger                    = Logger.getLogger(QuicAsyncChannelHandshake.class);
    // Identity information.
    private final        boolean                                        clientMode;
    private final        boolean                                        printLog;
    private final        QuicSoConfig                                   soConfig;
    private final        SslCertConfig                                  sslConfig;
    private final        String                                         tokenSni;
    final                QuicLocalTransportParameters                   localParameters;
    private final        DatagramChannel                                udpChannel;
    private final        SocketAddress                                  remoteAddress;
    private              SocketAddress                                  localSourceAddress;
    //
    // Connection ID (RFC 9000 §5.1).
    private final        byte[]                                         localCid;   // Local Connection ID.
    // QUIC version.
    private final        QuicVersion                                    firstVersion;
    private volatile     QuicVersion                                    quicVersion;
    private final        QuicPacketNumbers                              packetNumbers             = new QuicPacketNumbers();
    private              boolean                                        packetNumbersExhausted;
    private final        QuicEarlyPacketBuffer<QuicPacket.ParsedPacket> earlyPackets              = new QuicEarlyPacketBuffer<>();
    private              byte[]                                         originalDcid; // DCID carried in the client's first Initial, used only by the server for transport parameters.
    private              byte[]                                         remoteCid;  // Peer Connection ID, used as the DCID when sending.
    private              byte[]                                         applicationDestinationCid;
    private              byte[]                                         lastSentHandshakeCid;
    private              SocketAddress                                  lastSentHandshakeAddress;
    //
    // Packet protection keys per level [key, iv, hp].
    private final        QuicLongHeaderKeys                             longHeaderKeys            = new QuicLongHeaderKeys();
    // TLS engine, null when sslEnabled=false.
    private              QuicTlsEngine                                  tlsEngine;
    // Handshake state.
    private volatile     QuicHandshakeState                             state                     = QuicHandshakeState.INITIAL;
    private              QuicApplicationKeys                            applicationKeys;
    private final        QuicAeadUsage                                  aeadUsage                 = new QuicAeadUsage();
    private final        long                                           handshakeEncryptionLimit;
    private final        long[]                                         encryptedHandshakePackets = new long[2];
    //
    // Retry state (RFC 9000 §17.2.5 / §7.3).
    /** {@code true} once this client has accepted a Retry packet; guards the RFC 9000 §17.2.5.2 "at most one Retry" rule. */
    private              boolean                                        retryProcessed            = false;
    private              boolean                                        peerInitialProcessed;
    private              boolean                                        clientVersionSelected;
    /** Retry Token to echo in subsequent Initial packets, per RFC 9000 §8.1.2. */
    private              byte[]                                         initialToken              = new byte[0];
    /**
     * Source Connection ID carried in the server's Retry packet. The client must later verify the server's
     * {@code retry_source_connection_id} transport parameter equals this value (RFC 9000 §7.3).
     */
    private              byte[]                                         retrySourceCid;
    /** Cached ClientHello bytes, reused to retransmit Initial after Retry without touching TLS engine state. */
    private              byte[]                                         pendingClientHello;
    final                QuicEarlyData                                  earlyWrite;
    private final        QuicEarlyFlight                                earlyFlight;

    int acceptedEarlyBytes() {
        return acceptedEarlyData() && this.earlyFlight != null ? this.earlyFlight.sentBytes() : 0;
    }

    boolean acceptedEarlyData() {
        return this.tlsEngine != null && this.tlsEngine.acceptedClientEarlyData();
    }

    boolean rejectedEarlyFlight() {
        return this.earlyFlight != null && this.earlyFlight.started() && !acceptedEarlyData();
    }

    boolean earlyWriteCompleted() {
        return this.earlyFlight != null && this.earlyFlight.isComplete() && acceptedEarlyData();
    }

    private void discardEarlyWriteKeys() {
        if (this.earlyFlight != null) {
            this.earlyFlight.discardKeys();
        }
    }

    void sendEarlyFlight() throws Exception {
        if (this.earlyFlight != null) {
            this.earlyFlight.flush(QuicPathValidator.MIN_PATH_DATAGRAM, this::sendEarlyFrame);
        }
    }

    private boolean sendEarlyFrame(byte[] frame, byte[][] keys, boolean datagram) throws Exception {
        int width = this.sentPacketTracker.encodedPacketNumberLength(QuicSentPacketTracker.APPLICATION, this.packetNumbers.next(LEVEL_APP));
        int budget = QuicPacket.protectedLongHeaderSize(QuicPacket.TYPE_0RTT, this.remoteCid, this.localCid, null, width, frame.length, 0);
        if (budget > QuicPathValidator.MIN_PATH_DATAGRAM || !this.sentPacketTracker.fitsSendWindow(budget, null) || this.sentPacketTracker.pacingDelayNanos(budget, null) > 0) {
            return false;
        }

        long pn = nextAppPacketNumber();
        byte[] packet = QuicPacket.buildLongHeaderPacket(this.quicVersion, QuicPacket.TYPE_0RTT, this.remoteCid, this.localCid, null, pn, width, frame, keys[0], keys[1], keys[2], this.tlsEngine.clientEarlyCipher(), 0);
        int sent = sendPacket(packet);
        if (sent == 0) {
            return false;
        }

        this.sentPacketTracker.onApplicationPacketSent(pn, datagram ? null : frame, sent, true, true, null, false);
        this.idleTimer.sent(true);
        return true;
    }

    private final QuicPeerTransportParameters peerParameters = new QuicPeerTransportParameters();
    private       QuicInitConfigData          pendingServerConfig;

    // Local memory policy, not a transport parameter or application stream flow-control window.
    private final QuicCryptoReassembler     initialCrypto   = new QuicCryptoReassembler(QuicCryptoReassembler.DEFAULT_LIMIT);
    private final QuicCryptoReassembler     handshakeCrypto = new QuicCryptoReassembler(QuicCryptoReassembler.DEFAULT_LIMIT);
    private final QuicSentPacketTracker     sentPacketTracker;
    private final QuicAckTracker[]          handshakeAcks   = { new QuicAckTracker(), new QuicAckTracker() };
    private final QuicHandshakeFlight       handshakeFlight = new QuicHandshakeFlight();
    private       long                      receivedHandshakeBytes;
    private       long                      sentHandshakeBytes;
    private       boolean                   peerAddressValidated;
    private final QuicHandshakePacketWriter packetWriter;
    private       boolean                   recoveryStopped;
    private final QuicHandshakeRecovery     recovery;
    private       byte[]                    pendingHandshakeDone;
    private final QuicIdleTimer             idleTimer;

    private TerminalRoute terminalRoute;

    QuicSentPacketTracker getSentPacketTracker() {
        return this.sentPacketTracker;
    }

    synchronized TerminalRoute terminalRoute() {
        return this.terminalRoute;
    }

    static final class TerminalRoute {
        final int                 version;
        final long                deadline;
        final QuicClosingResponse response;

        TerminalRoute(int version, QuicClosingResponse response) {
            this.version = version;
            this.response = response;
            this.deadline = response.deadline;
        }

        TerminalRoute(int version, SocketAddress remote, byte[] flight, long ptoMillis) {
            this(version, null, remote, flight, ptoMillis);
        }

        TerminalRoute(int version, SocketAddress local, SocketAddress remote, byte[] flight, long ptoMillis) {
            this.version = version;
            this.response = flight == null ? null : new QuicClosingResponse(local, remote, flight, ptoMillis);
            this.deadline = this.response == null ? QuicCloseExpiry.deadlineAfter(ptoMillis) : this.response.deadline;
        }
    }

    boolean isHandshakeAddress(SocketAddress address) {
        return this.remoteAddress.equals(address);
    }

    boolean isHandshakePath(SocketAddress local, SocketAddress remote) {
        return this.isHandshakeAddress(remote) && (this.localSourceAddress == null || this.localSourceAddress.equals(local));
    }

    synchronized long receivedHandshakeBytes() {
        return this.receivedHandshakeBytes;
    }

    synchronized void recordReceivedDatagram(int bytes) {
        if (bytes <= 0) {
            return;
        }

        this.receivedHandshakeBytes = Math.min(Long.MAX_VALUE / 3, this.receivedHandshakeBytes + bytes);
        if (amplificationLimited()) {
            updateHandshakeProbeBudget();
        }
    }

    boolean amplificationLimited() {
        return !this.clientMode && isSslEnabled() && !this.peerAddressValidated;
    }

    long handshakeSendAllowance() {
        return amplificationLimited() ? amplificationCredit() : Long.MAX_VALUE;
    }

    private long amplificationCredit() {
        return this.receivedHandshakeBytes * 3 - this.sentHandshakeBytes;
    }

    int protectedHandshakeSize(int level, int payloadLength, int minimumSize) {
        boolean initial = level == LEVEL_INITIAL;
        long next = peekNextPacketNumber(level);
        int width = this.sentPacketTracker.encodedPacketNumberLength(level, next);
        return QuicPacket.protectedLongHeaderSize(initial ? QuicPacket.TYPE_INITIAL : QuicPacket.TYPE_HANDSHAKE, this.remoteCid, this.localCid, this.initialToken, width, payloadLength, minimumSize);
    }

    private void updateHandshakeProbeBudget() {
        long credit = amplificationCredit();
        this.sentPacketTracker.allowHandshakeProbes(credit >= QuicPathValidator.MIN_PATH_DATAGRAM, credit >= protectedHandshakeSize(LEVEL_HANDSHAKE, 1, 0));
    }

    synchronized QuicIdleTimer connectionIdleTimer(long peerMillis) {
        this.idleTimer.setPeerTimeout(peerMillis);
        this.recovery.transferIdleExpiry();
        return this.idleTimer;
    }

    synchronized void stopRecovery() {
        if (this.recoveryStopped) {
            return;
        }

        this.recoveryStopped = true;
        discardEarlyWriteKeys();
        Future<?> recovery = this.recovery.detach();
        discardInitialKeys();
        this.handshakeFlight.clear();
        this.handshakeAcks[LEVEL_HANDSHAKE] = null;
        this.sentPacketTracker.discardSpace(LEVEL_HANDSHAKE);
        this.handshakeCrypto.finish();
        this.longHeaderKeys.discardHandshake();
        if (this.tlsEngine != null) {
            this.tlsEngine.discardHandshakeKeys();
            this.tlsEngine.discardApplicationKeys();
        }
        if (recovery != null) {
            try {
                recovery.cancel(false);
            } catch (Throwable callbackFailure) {
                logger.error("QUIC handshake recovery cancellation listener threw during cleanup", callbackFailure);
            }
        }
    }

    synchronized boolean isRecoveryStopped() {
        return this.recoveryStopped;
    }

    synchronized void startRecovery(SoContextService context, Consumer<Throwable> failureHandler) {
        this.recovery.start(context, failureHandler);
    }

    boolean hasClientHandshakeKeys() {
        return this.longHeaderKeys.handshakeKeys(true) != null;
    }

    void failRecovery(Exception e) {
        if (e instanceof QuicException && ((QuicException) e).getErrorCode() == QuicErrorCode.AEAD_LIMIT_REACHED) {
            try {
                sendTransportClose(QuicErrorCode.AEAD_LIMIT_REACHED, 0);
            } catch (Exception exhausted) {
                e.addSuppressed(exhausted);
            }
        }
        this.state = QuicHandshakeState.CLOSED;
        destroyApplicationKeys();
        stopRecovery();
    }

    synchronized void enqueueHandshake(int level, byte[] frame) {
        if (this.recoveryStopped || level == LEVEL_INITIAL && this.longHeaderKeys.initialDiscarded()) {
            return;
        }

        this.handshakeFlight.enqueue(level, frame);
    }

    int handshakePayloadBudget(int level) {
        // Allow the peer to choose a 20-byte CID, and allow a four-byte PN on retransmission.
        int header = 7 + 20 + this.localCid.length + 2 + 4;
        if (level == LEVEL_INITIAL) {
            int token = this.initialToken == null ? 0 : this.initialToken.length;
            header += QuicVarInt.encodedLength(token) + token;
        }
        return QuicPathValidator.MIN_PATH_DATAGRAM - header - QuicCrypto.GCM_TAG_LENGTH;
    }

    private void sendHandshakeCrypto(int level, byte[] data) throws Exception {
        this.handshakeFlight.enqueueCrypto(level, level == LEVEL_INITIAL, data, handshakePayloadBudget(level));
        flushHandshakeOutput();
    }

    synchronized boolean flushHandshakeOutput() throws Exception {
        return this.packetWriter.flush();
    }

    byte[] buildProtectedHandshakePacket(int level, long pn, byte[] payload, byte[][] keys, int minimumSize) throws Exception {
        boolean initial = level == LEVEL_INITIAL;
        int width = this.sentPacketTracker.encodedPacketNumberLength(level, pn);
        byte[] packet = QuicPacket.buildLongHeaderPacket(this.quicVersion, initial ? QuicPacket.TYPE_INITIAL : QuicPacket.TYPE_HANDSHAKE, this.remoteCid, this.localCid, initial && this.clientMode ? this.initialToken : null, pn, width, payload, keys[0], keys[1], keys[2],//
                initial ? net.hasor.neta.channel.transport.quic.crypto.QuicCipher.TLS_AES_128_GCM_SHA256 : negotiatedCipher(), minimumSize);
        this.encryptedHandshakePackets[level]++;
        return packet;
    }

    boolean sendHandshakeProbe(int level) throws Exception {
        return this.packetWriter.probe(level);
    }

    boolean sendHandshakePacket(int level, byte[] frame) throws Exception {
        return sendHandshakePacket(level, frame, false);
    }

    synchronized boolean sendHandshakePacket(int level, byte[] frame, boolean probe) throws Exception {
        return this.packetWriter.send(level, frame, probe);
    }

    synchronized void receiveHandshakeFrames(QuicPacket.ParsedPacket parsed, int level) throws QuicException {
        if (this.recoveryStopped) {
            return;
        }
        if (!isSslEnabled()) {
            checkPeerClose(parsed.payload);
            return;
        }

        long receivedAt = parsed.receivedAt == 0 ? System.nanoTime() : parsed.receivedAt;
        boolean eliciting = checkHandshakeFrames(parsed.payload, level, receivedAt);
        // Initial keys can still authenticate retransmissions after TLS has consumed the Hello.
        if (level == LEVEL_INITIAL && this.initialCrypto.isFinished()) {
            QuicHandshakeCrypto.receive(this.initialCrypto, parsed.payload);
        }
        this.idleTimer.received();
        this.handshakeAcks[level].onPacketReceived(parsed.packetNumber, eliciting, receivedAt);
    }

    void discardInitialKeys() {
        if (!this.longHeaderKeys.discardInitial()) {
            return;
        }
        this.sentPacketTracker.discardSpace(LEVEL_INITIAL);
        this.handshakeFlight.discard(LEVEL_INITIAL);
        this.handshakeAcks[LEVEL_INITIAL] = null;
        this.initialCrypto.finish();
        this.pendingClientHello = null;
        this.initialToken = null;
    }

    /**
     * Creates a new handshake handler for the given role, configuration, and UDP transport.
     */
    QuicAsyncChannelHandshake(boolean clientMode, QuicSoConfig soConfig, DatagramChannel udpChannel, SocketAddress remoteAddress, boolean printLog) {
        this(clientMode, soConfig, soConfig.getQuicVersion(), udpChannel, remoteAddress, printLog);
    }

    /**
     * Creates a handshake handler using an explicitly specified QUIC version.
     * This constructor is used when a client receives a Version Negotiation packet (RFC 9000 §6)
     * and restarts the handshake using a version declared by the server.
     */
    QuicAsyncChannelHandshake(boolean clientMode, QuicSoConfig soConfig, QuicVersion overrideVersion, DatagramChannel udpChannel, SocketAddress remoteAddress, boolean printLog) {
        this(clientMode, soConfig, new QuicProvider.EndpointSettings(soConfig), overrideVersion, udpChannel, remoteAddress, printLog);
    }

    QuicAsyncChannelHandshake(boolean clientMode, QuicSoConfig soConfig, QuicProvider.EndpointSettings endpoint, QuicVersion overrideVersion, DatagramChannel udpChannel, SocketAddress remoteAddress, boolean printLog) {
        this(clientMode, soConfig, endpoint, overrideVersion, udpChannel, remoteAddress, printLog, QuicApplicationKeys.CONFIDENTIALITY_LIMIT);
    }

    QuicAsyncChannelHandshake(boolean clientMode, QuicSoConfig soConfig, QuicProvider.EndpointSettings endpoint, QuicVersion overrideVersion, DatagramChannel udpChannel, SocketAddress remoteAddress, boolean printLog, long handshakeEncryptionLimit) {
        this.handshakeEncryptionLimit = handshakeEncryptionLimit;
        this.earlyWrite = clientMode ? endpoint.earlyData : null;
        this.earlyFlight = this.earlyWrite == null ? null : new QuicEarlyFlight(this.earlyWrite.payload, this.earlyWrite.mode == QuicEarlyData.Mode.DATAGRAM, this.earlyWrite.streamId(), this.earlyWrite.fin);
        this.sslConfig = endpoint.sslConfig;
        this.tokenSni = clientMode && this.sslConfig != null && remoteAddress instanceof InetSocketAddress address ? SslCertHelper.resolveClientSni(this.sslConfig, SslCertHelper.resolvePeerHost(this.sslConfig, address.getHostString())) : null;
        this.localParameters = new QuicLocalTransportParameters(soConfig, endpoint.maxUdpPayloadSize);
        this.clientMode = clientMode;
        this.sentPacketTracker = new QuicSentPacketTracker(clientMode);
        this.soConfig = soConfig;
        this.idleTimer = new QuicIdleTimer(this.localParameters.getIdleTimeout(), 0, System::nanoTime);
        this.recovery = new QuicHandshakeRecovery(this, this.sentPacketTracker, this.idleTimer, udpChannel, soConfig);
        this.packetWriter = new QuicHandshakePacketWriter(this, this.sentPacketTracker, this.handshakeAcks, this.handshakeFlight, this.idleTimer, this.recovery);
        this.udpChannel = udpChannel;
        this.remoteAddress = remoteAddress;
        this.firstVersion = overrideVersion;
        this.quicVersion = overrideVersion;
        this.printLog = printLog;

        // Each handshake attempt starts with a fresh local connection ID.
        this.localCid = new byte[endpoint.cidLength];
        new SecureRandom().nextBytes(this.localCid);
        this.remoteCid = new byte[0]; // will be set during handshake
    }

    /**
     * Concatenates two byte arrays.
     */
    static byte[] concat(byte[] a, byte[] b) {
        byte[] result = new byte[a.length + b.length];
        System.arraycopy(a, 0, result, 0, a.length);
        System.arraycopy(b, 0, result, a.length, b.length);
        return result;
    }

    /**
     * Maps LEVEL_* integer constants to the internal enum values.
     */
    static QuicHandshakeState levelToState(int level) {
        switch (level) {
            case LEVEL_INITIAL:
                return QuicHandshakeState.INITIAL;
            case LEVEL_HANDSHAKE:
                return QuicHandshakeState.HANDSHAKE;
            case LEVEL_APP:
                return QuicHandshakeState.ESTABLISHED;
            default:
                throw new IllegalArgumentException("Unknown level: " + level);
        }
    }

    public boolean isClientMode() {
        return this.clientMode;
    }

    synchronized boolean canUseApplicationData() {
        // Application receive keys are installed only after TLS verifies the peer Finished.
        return isEstablished() || this.applicationKeys != null && !this.recoveryStopped && !isAborted();
    }

    private void establish() {
        this.sentPacketTracker.confirmHandshake();
        this.state = QuicHandshakeState.ESTABLISHED;
    }

    public boolean isEstablished() {
        return this.state == QuicHandshakeState.ESTABLISHED;
    }

    /**
     * Returns whether the connection was explicitly closed during the handshake phase; when true,
     * the caller should discard the current handler.
     */
    public boolean isAborted() {
        return this.state == QuicHandshakeState.CLOSED;
    }

    /** Returns the current handshake phase. */
    public QuicHandshakeState getHandshakeState() {
        return this.state;
    }

    public byte[] getLocalCid() {
        return this.localCid;
    }

    public byte[] getRemoteCid() {
        return this.remoteCid;
    }

    synchronized SocketAddress initialCidUsedAddress() {
        return Arrays.equals(this.remoteCid, this.lastSentHandshakeCid) ? this.lastSentHandshakeAddress : null;
    }

    synchronized void useRemoteApplicationCid(byte[] cid) {
        this.applicationDestinationCid = cid;
    }

    synchronized byte[] applicationDestinationCid() {
        return this.applicationDestinationCid == null ? this.remoteCid : this.applicationDestinationCid;
    }

    private boolean acceptsPeerSourceCid(byte[] source) {
        return !this.peerInitialProcessed || (source == null ? this.remoteCid.length == 0 : Arrays.equals(this.remoteCid, source));
    }

    private boolean bindPeerInitialCid(byte[] source) {
        if (this.peerInitialProcessed) {
            return acceptsPeerSourceCid(source);
        }
        this.remoteCid = source != null ? source.clone() : new byte[0];
        this.peerInitialProcessed = true;
        return true;
    }

    synchronized boolean acceptsServerHandshakePacket(QuicPacket.ParsedPacket packet) {
        return acceptsPeerSourceCid(packet.scid) && (packet.version == this.quicVersion.getVersion() || packet.packetType == QuicPacket.TYPE_INITIAL && this.longHeaderKeys.originalClientKeys() != null && packet.version == this.firstVersion.getVersion());
    }

    public QuicVersion getQuicVersion() {
        return this.quicVersion;
    }

    public QuicTlsEngine getTlsEngine() {
        return this.tlsEngine;
    }

    boolean hasHandshakeKeys() {
        return this.longHeaderKeys.handshakeKeys(false) != null && this.longHeaderKeys.handshakeKeys(true) != null;
    }

    SslCertConfig sslConfig() {
        return this.sslConfig;
    }

    public boolean isSslEnabled() {
        return this.sslConfig != null;
    }

    public long nextInitialPacketNumber() {
        return reservePacketNumbers(LEVEL_INITIAL, 1);
    }

    public long nextHandshakePacketNumber() {
        return reservePacketNumbers(LEVEL_HANDSHAKE, 1);
    }

    public long nextAppPacketNumber() {
        return reservePacketNumbers(LEVEL_APP, 1);
    }

    synchronized long reservePacketNumbers(int level, long count) {
        return this.packetNumbers.reserve(level, count, this::checkSendNumber);
    }

    long peekNextPacketNumber(int level) {
        return this.packetNumbers.next(level);
    }

    // RFC 9000 §12.3: exhaustion ends the whole connection, even when
    // another space still has keys and could otherwise carry a close.
    private void checkSendNumber(long nextNumber) {
        if (this.packetNumbersExhausted) {
            throw new IllegalStateException("QUIC packet number space exhausted");
        }
        if (nextNumber >= (1L << 62) - 1 && isSslEnabled()) {
            this.packetNumbersExhausted = true;
            this.state = QuicHandshakeState.CLOSED;
            stopRecovery();
            destroyApplicationKeys();
            throw new IllegalStateException("QUIC packet number space exhausted");
        }
    }

    // Key accessors.

    public void updateMaxInitialPacketNumber(long pn) {
        this.packetNumbers.recordReceived(LEVEL_INITIAL, pn);
    }

    public void updateMaxHandshakePacketNumber(long pn) {
        this.packetNumbers.recordReceived(LEVEL_HANDSHAKE, pn);
    }

    // Initialization.

    public void updateMaxAppPacketNumber(long pn) {
        this.packetNumbers.recordReceived(LEVEL_APP, pn);
    }

    public long getMaxInitialPacketNumber() {
        return this.packetNumbers.largestReceived(LEVEL_INITIAL);
    }

    public long getMaxHandshakePacketNumber() {
        return this.packetNumbers.largestReceived(LEVEL_HANDSHAKE);
    }

    // Server-side handshake processing.

    /**
     * Returns the largest 1-RTT packet number currently <em>received</em> from the peer, used for
     * ACK generation and packet number decoding.
     */
    public long getLastRcvAppPacketNumber() {
        return this.packetNumbers.largestReceived(LEVEL_APP);
    }

    /**
     * Returns the packet number of the most recently <em>sent</em> 1-RTT packet.
     */
    public long getLastSndAppPacketNumber() {
        return this.packetNumbers.next(LEVEL_APP) - 1;
    }

    /**
     * Returns the keys used by the current endpoint for sending at the specified level; client
     * mode uses client keys, server mode uses server keys.
     */
    public byte[][] getSendKeys(QuicHandshakeState level) {
        switch (level) {
            case INITIAL:
                return this.longHeaderKeys.initialKeys(this.clientMode);
            case HANDSHAKE:
                return this.longHeaderKeys.handshakeKeys(this.clientMode);
            default:
                return null;
        }
    }

    /**
     * Returns the keys used by the current endpoint for receiving at the specified level; client
     * mode uses server keys, server mode uses client keys.
     */
    public byte[][] getRecvKeys(QuicHandshakeState level) {
        switch (level) {
            case INITIAL:
                return this.longHeaderKeys.initialKeys(!this.clientMode);
            case HANDSHAKE:
                return this.longHeaderKeys.handshakeKeys(!this.clientMode);
            default:
                return null;
        }
    }

    // Client-side handshake processing.

    /**
     * Derives Initial encryption keys from the given Destination Connection ID; must be called
     * before sending or processing any Initial packet. The first call also fixes
     * {@code originalDcid}; subsequent calls (e.g. after a Retry) only re-derive keys.
     */
    public synchronized void deriveInitialKeys(byte[] originalDcid) throws Exception {
        if (this.longHeaderKeys.initialDiscarded() || this.recoveryStopped) {
            throw new IllegalStateException("Initial keys have been discarded");
        }

        if (this.originalDcid == null) {
            // Capture the first DCID chosen by the client (or observed by the server on the very
            // first Initial); RFC 9000 §7.3 requires this to later be echoed as a transport parameter.
            this.originalDcid = originalDcid;
        }
        this.longHeaderKeys.deriveInitial(originalDcid, this.quicVersion);
        this.encryptedHandshakePackets[LEVEL_INITIAL] = 0;
    }

    void restoreServerRetry(byte[] originalCid, byte[] retryCid) {
        if (this.clientMode) {
            throw new IllegalStateException("Server Retry state required");
        }

        this.originalDcid = originalCid.clone();
        this.retrySourceCid = retryCid.clone();
        validatePeerAddress();
    }

    void validatePeerAddress() {
        this.peerAddressValidated = true;
        this.sentPacketTracker.allowHandshakeProbes(true, true);
    }

    void rejectInitial(QuicPacket.ParsedPacket parsed, long errorCode) throws Exception {
        this.remoteCid = parsed.scid;
        if (!isSslEnabled()) {
            this.state = QuicHandshakeState.CLOSED;
            stopRecovery();
            byte[] close = concat(QuicVarInt.encode(QuicFrameType.CONNECTION_CLOSE), QuicVarInt.encode(errorCode));
            close = concat(close, new byte[] { 0, 0 });
            sendPacket(QuicPacket.buildRawLongHeaderPacket(this.quicVersion, QuicPacket.TYPE_INITIAL, this.remoteCid, this.localCid, null, nextInitialPacketNumber(), close));
            return;
        }

        sendTransportClose(errorCode, 0);
    }

    /**
     * Initializes the TLS engine: server mode creates a QuicTlsEngine from the certificate and
     * private key, while client mode creates the client-side engine.
     */
    public void initTlsEngine() throws Exception {
        initTlsEngine(0);
    }

    void initTlsEngine(int originalVersion) throws Exception {
        initTlsEngine(originalVersion, this.clientMode ? null : QuicTlsCredentials.load(this.sslConfig));
    }

    void initTlsEngine(int originalVersion, QuicTlsCredentials credentials) throws Exception {
        initTlsEngine(originalVersion, credentials, null);
    }

    void initTlsEngine(int originalVersion, QuicTlsCredentials credentials, QuicResumptionCache serverCache) throws Exception {
        if (!isSslEnabled()) {
            this.tlsEngine = null;
            return;
        }
        logger.info("[QUIC-HS] TLS begin, provider=Neta QUIC TLS, peer=" + this.remoteAddress);
        String peerHost = this.clientMode && this.remoteAddress instanceof InetSocketAddress address ? address.getHostString() : null;
        this.tlsEngine = new QuicTlsEngine(this.sslConfig, this.localParameters, null, this.clientMode, peerHost, this.quicVersion, originalVersion, credentials);
        if (this.clientMode && this.remoteAddress instanceof InetSocketAddress peer) {
            this.tlsEngine.setResumptionPeerPort(peer.getPort());
            QuicTicketPolicy policy = this.soConfig.getTicketPolicy();
            if (policy != null) {
                QuicTlsTicketPolicy.configure(this.tlsEngine, policy, peer);
            }
        }
        if (!this.clientMode && this.udpChannel.getLocalAddress() instanceof InetSocketAddress local) {
            this.tlsEngine.setResumptionLocalPort(local.getPort());
        }
        this.tlsEngine.setServerResumptionCache(serverCache);
    }

    /**
     * Processes an Initial packet received by the server: extracts CRYPTO frames, drives the TLS
     * engine, and sends ServerHello plus server handshake messages.
     */
    public synchronized boolean processServerInitial(QuicPacket.ParsedPacket parsed, SocketAddress clientAddr) throws Exception {
        if (this.recoveryStopped || this.longHeaderKeys.initialDiscarded() || isAborted() || isEstablished()) {
            return false;
        }

        if (!bindPeerInitialCid(parsed.scid)) {
            return false;
        }
        receiveHandshakeFrames(parsed, LEVEL_INITIAL);
        updateMaxInitialPacketNumber(parsed.packetNumber);
        if (this.printLog) {
            logger.info("[QUIC-HS] processServerInitial state=" + this.state + " pn=" + parsed.packetNumber + " payLen=" + (parsed.payload != null ? parsed.payload.length : -1) + " from " + clientAddr);
        }
        if (this.state != QuicHandshakeState.INITIAL) {
            logger.debug("processServerInitial: state=" + this.state + " (not INITIAL), ignoring retransmitted Initial pn=" + parsed.packetNumber);
            flushHandshakeOutput();
            return false;
        }

        // Extract CRYPTO frame from payload
        if (ArrayUtils.isEmpty(parsed.payload)) {
            logger.warn("processServerInitial: empty/null payload, packet may have no CRYPTO frame");
            return false;
        }
        if (!QuicHandshakeCrypto.receive(this.initialCrypto, parsed.payload)) {
            flushHandshakeOutput();
            return false;
        }
        if (!isSslEnabled()) {
            this.initialCrypto.finish();
            return processServerInitialNoTls(clientAddr);
        }

        byte[] clientHello = QuicHandshakeCrypto.readFlight(this.initialCrypto, 1);
        if (clientHello == null) {
            flushHandshakeOutput();
            return false;
        }

        boolean processed = processServerInitialWithTls(clientHello, clientAddr);
        if (processed) {
            this.initialCrypto.finish();
        }
        return processed;
    }

    private boolean processServerInitialWithTls(byte[] clientHello, SocketAddress clientAddr) throws Exception {
        if (this.printLog) {
            String prefix = HexFormat.ofDelimiter(" ").formatHex(clientHello, 0, Math.min(clientHello.length, 16));
            logger.info("[QUIC-HS] ClientHello data[" + clientHello.length + "]: " + prefix);
        }
        // Process ClientHello via the TLS engine.
        // RFC 9000 §7.3 requires the server to include original_destination_connection_id and
        // initial_source_connection_id inside the EncryptedExtensions transport parameters.
        this.tlsEngine.setConnectionIds(this.localCid, this.originalDcid);
        this.tlsEngine.setRetrySourceConnectionId(this.retrySourceCid);
        if (!this.tlsEngine.processClientHello(clientHello)) {
            logger.error("Failed to process ClientHello");
            return false;
        }

        QuicVersion negotiated = this.tlsEngine.negotiatedVersion();
        if (negotiated != this.quicVersion) {
            this.longHeaderKeys.retainOriginalClientKeys();
            this.quicVersion = negotiated;
            deriveInitialKeys(this.retrySourceCid != null ? this.retrySourceCid : this.originalDcid);
        }

        if (this.tlsEngine.getServerHandshakeKeys() == null) {
            this.initialCrypto.consumeContiguous();
            sendHandshakeCrypto(LEVEL_INITIAL, this.tlsEngine.getServerHelloBytes());
            return false;
        }

        // Handshake ACKs can arrive before Finished. Decode them using the ClientHello parameters.
        this.pendingServerConfig = readPeerConfig(clientAddr);

        // Extract and install Handshake-level keys from the TLS engine.
        this.longHeaderKeys.installHandshake(this.tlsEngine.getClientHandshakeKeys(), this.tlsEngine.getServerHandshakeKeys());

        // Diagnostic logging: output key TLS handshake information for troubleshooting.
        if (this.printLog) {
            logger.info("[QUIC-HS] TLS negotiation: ALPN=" + this.tlsEngine.getNegotiatedAlpn() + " SNI=" + this.tlsEngine.getPeerSniHost());
        }

        sendHandshakeCrypto(LEVEL_INITIAL, this.tlsEngine.getServerHelloBytes());
        sendHandshakeCrypto(LEVEL_HANDSHAKE, this.tlsEngine.getHandshakeBytes());

        this.state = QuicHandshakeState.HANDSHAKE;
        return true;
    }

    // 1-RTT packet building.

    private boolean processServerInitialNoTls(SocketAddress clientAddr) throws Exception {
        // In non-TLS mode, send back a minimal ServerHello-like Initial and then switch directly to ESTABLISHED.
        byte[] ackFrame = QuicControlFrames.buildAckFrame(this.packetNumbers.largestReceived(LEVEL_INITIAL), 0);
        byte[] cryptoFrame = QuicControlFrames.buildCryptoFrame(0, new byte[0]);
        byte[] payload = concat(ackFrame, cryptoFrame);

        long pn = nextInitialPacketNumber();
        byte[] packet = QuicPacket.buildRawLongHeaderPacket(this.quicVersion, QuicPacket.TYPE_INITIAL,//
                this.remoteCid, this.localCid, new byte[0], pn, payload);
        sendPacket(packet, clientAddr);

        establish();
        return true;
    }

    // Packet sending.

    /**
     * Processes a Handshake packet received by the server: verifies the client's Finished and
     * switches to ESTABLISHED.
     */
    public synchronized boolean processServerHandshake(QuicPacket.ParsedPacket parsed, SocketAddress clientAddr) throws Exception {
        if (this.recoveryStopped) {
            return false;
        }
        if (this.state != QuicHandshakeState.HANDSHAKE) {
            return false;
        }

        updateMaxHandshakePacketNumber(parsed.packetNumber);
        validatePeerAddress();
        receiveHandshakeFrames(parsed, LEVEL_HANDSHAKE);
        discardInitialKeys();

        byte[] clientFinished = null;
        if (QuicHandshakeCrypto.receive(this.handshakeCrypto, parsed.payload)) {
            clientFinished = isSslEnabled() && this.tlsEngine.requestsClientCertificate() ? QuicHandshakeCrypto.readFlight(this.handshakeCrypto, 11, -15, 20) : QuicHandshakeCrypto.readFlight(this.handshakeCrypto, 20);
        }
        if (clientFinished == null) {
            flushHandshakeOutput();
            return false;
        }

        if (isSslEnabled()) {
            this.tlsEngine.verifyClientFinished(clientFinished);
            var trace = this.soConfig.handshakeTrace;
            if (trace != null)
                trace.accept(clientAddr, "TLS peer authentication and Finished verified");

            // Install 1-RTT application keys.
            installApplicationKeys();
            this.applicationKeys.confirmHandshake();
        }

        // The server confirms the handshake on verified Finished and immediately retires Handshake keys.
        stopRecovery();

        // HANDSHAKE_DONE, rather than a Handshake ACK, confirms the handshake to the client.
        byte[] handshakeDone = QuicControlFrames.buildHandshakeDoneFrame();
        try {
            if (!sendHandshakeDone(handshakeDone, clientAddr)) {
                this.pendingHandshakeDone = handshakeDone;
            }
        } catch (Exception failure) {
            try {
                sendTransportClose(failure instanceof QuicException ? ((QuicException) failure).getErrorCode() : QuicErrorCode.INTERNAL_ERROR, 0);
            } catch (Exception closeFailure) {
                if (closeFailure != failure) {
                    failure.addSuppressed(closeFailure);
                }
            } finally {
                destroyApplicationKeys();
            }
            throw failure;
        }

        establish();
        if (this.printLog) {
            logger.info("[QUIC-HS] complete (server mode), remote=" + clientAddr);
        }
        return true;
    }

    private boolean sendHandshakeDone(byte[] frame, SocketAddress address) throws Exception {
        byte[] payload = frame;
        if (isSslEnabled()) {
            int size = Math.max(minimumResetTriggerSize(), applicationPacketSize(frame.length));
            if (!this.sentPacketTracker.fitsSendWindow(size, null) || this.sentPacketTracker.pacingDelayNanos(size, null) > 0) {
                return false;
            }
            payload = padControlFrame(frame, size);
        }
        byte[] packet = build1RttPacket(payload);
        if (sendPacket(packet, address) == 0) {
            return false;
        }
        long pn = getLastSndAppPacketNumber();
        this.idleTimer.sent(true);
        this.sentPacketTracker.onPacketSent(pn, frame, packet.length, true);
        applicationPacketSent(pn, null);
        return true;
    }

    /**
     * Initiates the client-side QUIC handshake by sending an Initial packet carrying a TLS
     * ClientHello CRYPTO frame.
     */
    public synchronized void initiateClientHandshake(SocketAddress serverAddr) throws Exception {
        if (this.recoveryStopped) {
            throw new java.io.IOException("QUIC handshake has been stopped");
        }

        // The client first generates a DCID for the server.
        int cidLen = isSslEnabled() ? Math.max(8, this.localCid.length) : this.localCid.length;
        this.remoteCid = new byte[cidLen];
        new SecureRandom().nextBytes(this.remoteCid);

        // Derive Initial keys from the DCID chosen by the client.
        deriveInitialKeys(this.remoteCid);

        if (isSslEnabled()) {
            if (this.remoteAddress instanceof InetSocketAddress server) {
                this.initialToken = QuicAddressTokenCache.CLIENT.take(this.sslConfig, this.tokenSni, server, this.quicVersion.getVersion());
            }
            // RFC 9000 §7.3: the client MUST advertise initial_source_connection_id in its
            // transport parameters. Push the SCID (= our localCid) into the TLS engine before
            // encoding the ClientHello so the transport parameter extension includes it.
            this.tlsEngine.setConnectionIds(this.localCid, null);
            // Generate ClientHello via the TLS engine and cache it so we can retransmit it verbatim
            // after processing a Retry without re-driving the TLS engine state machine.
            if (this.earlyWrite != null && (this.earlyWrite.mode != QuicEarlyData.Mode.DATAGRAM || !this.soConfig.isDisableDatagram())) {
                this.tlsEngine.offerEarlyData(this.earlyWrite::permittedBy);
            }
            byte[] clientHello = this.tlsEngine.generateClientHello();
            if (this.earlyFlight != null) {
                this.earlyFlight.useKeys(this.tlsEngine.clientEarlyWriteKeys(clientHello));
            }
            this.pendingClientHello = clientHello;
            sendHandshakeCrypto(LEVEL_INITIAL, clientHello);
            sendEarlyFlight();
        } else {
            // In non-TLS mode, send a minimal Initial packet with an empty CRYPTO payload.
            byte[] cryptoFrame = QuicControlFrames.buildCryptoFrame(0, new byte[0]);
            long pn = nextInitialPacketNumber();
            byte[] packet = QuicPacket.buildRawLongHeaderPacket(this.quicVersion, QuicPacket.TYPE_INITIAL,//
                    this.remoteCid, this.localCid, this.initialToken, pn, cryptoFrame);
            sendPacket(packet, serverAddr);
        }

        this.state = QuicHandshakeState.HANDSHAKE;
    }

    void rememberAddressToken(byte[] frame, int offset, int length) {
        if (this.sslConfig != null && this.remoteAddress instanceof InetSocketAddress server) {
            QuicAddressTokenCache.CLIENT.remember(this.sslConfig, this.tokenSni, server, this.quicVersion.getVersion(), frame, offset, length);
        }
    }

    /**
     * Processes a server-issued Retry packet on the client side, per RFC 9000 §17.2.5 and RFC 9001 §5.8.
     * <p>The Retry is accepted when all of the following hold:
     * <ul>
     *   <li>No prior Retry has been accepted (RFC 9000 §17.2.5.2 — at most one Retry per attempt).</li>
     *   <li>Retry DCID equals the client's original SCID ({@link #localCid}).</li>
     *   <li>Retry SCID differs from the original DCID and the token is non-empty.</li>
     *   <li>No server Initial has been processed.</li>
     *   <li>Retry version matches the current handshake version.</li>
     *   <li>The Retry Integrity Tag validates against the original DCID (RFC 9001 §5.8).</li>
     * </ul>
     * On success, Initial keys are re-derived from the Retry SCID and the Initial packet is
     * retransmitted with the Retry Token attached.
     * @param retry     parsed Retry packet
     * @param retryWire raw on-the-wire Retry bytes (for integrity-tag verification)
     * @return {@code true} when the Retry was accepted and a new Initial has been sent
     */
    public synchronized boolean processRetry(QuicRetryPacket retry, byte[] retryWire) throws Exception {
        if (this.recoveryStopped) {
            return false;
        }
        if (!this.clientMode) {
            return false;
        }
        if (retry == null || retryWire == null) {
            return false;
        }
        if (this.retryProcessed || this.peerInitialProcessed) {
            if (this.printLog) {
                logger.info("[QUIC-HS] ignoring additional Retry: already processed one (RFC 9000 §17.2.5.2)");
            }
            return false;
        }
        if (this.state != QuicHandshakeState.HANDSHAKE) {
            if (this.printLog) {
                logger.info("[QUIC-HS] ignoring Retry in state=" + this.state);
            }
            return false;
        }
        if (retry.getVersion() != this.quicVersion.getVersion()) {
            if (this.printLog) {
                logger.info("[QUIC-HS] ignoring Retry with version mismatch: retry=0x" //
                        + String.format("%08x", retry.getVersion()) + " expected=0x" //
                        + String.format("%08x", this.quicVersion.getVersion()));
            }
            return false;
        }
        if (retry.getScid() == null || Arrays.equals(retry.getScid(), this.originalDcid) || ArrayUtils.isEmpty(retry.getRetryToken())) {
            return false;
        }
        if (retry.getDcid() == null || !Arrays.equals(retry.getDcid(), this.localCid)) {
            logger.warn("[QUIC-HS] discarding Retry whose DCID does not match our SCID (RFC 9000 §17.2.5.2)");
            return false;
        }
        if (this.originalDcid == null) {
            return false;
        }
        if (!QuicCrypto.verifyRetryIntegrityTag(this.originalDcid, retryWire, this.quicVersion)) {
            logger.warn("[QUIC-HS] discarding Retry with invalid Integrity Tag (RFC 9001 §5.8)");
            return false;
        }

        // Retry accepted — apply the new state.
        this.idleTimer.received();
        this.retryProcessed = true;
        this.initialToken = retry.getRetryToken();
        this.retrySourceCid = Arrays.copyOf(retry.getScid(), retry.getScid().length);
        this.remoteCid = Arrays.copyOf(retry.getScid(), retry.getScid().length);
        this.sentPacketTracker.resetRecoveryForRetry();
        this.handshakeFlight.clear();
        this.handshakeAcks[LEVEL_INITIAL].commitGeneratedAck();

        // Re-derive Initial keys using the server's new Source Connection ID (per RFC 9001 §5.2 / §5.8).
        deriveInitialKeys(this.remoteCid);

        // Per RFC 9000 §17.2.5.2 the Initial packet number space is not reset; we simply emit the
        // next Initial with the new token, new DCID, and newly derived keys. Reuse the cached
        // ClientHello bytes so the TLS engine state stays untouched.
        if (isSslEnabled()) {
            if (this.pendingClientHello == null) {
                logger.error("[QUIC-HS] cannot retransmit Initial after Retry: ClientHello not cached");
                return false;
            }

            this.handshakeFlight.restartInitialCrypto();
            if (this.earlyFlight != null) {
                this.earlyFlight.restart();
            }
            sendHandshakeCrypto(LEVEL_INITIAL, this.pendingClientHello);
            sendEarlyFlight();
        } else {
            long pn = nextInitialPacketNumber();
            byte[] cryptoFrame = QuicControlFrames.buildCryptoFrame(0, new byte[0]);
            byte[] packet = QuicPacket.buildRawLongHeaderPacket(this.quicVersion, QuicPacket.TYPE_INITIAL,//
                    this.remoteCid, this.localCid, this.initialToken, pn, cryptoFrame);
            sendPacket(packet, this.remoteAddress);
        }
        if (this.printLog) {
            logger.info("[QUIC-HS] Retry accepted; re-sent Initial with token len=" + this.initialToken.length //
                    + " new DCID len=" + this.remoteCid.length);
        }
        return true;
    }

    /** Returns {@code true} when a Retry packet has already been consumed by this client handshake. */
    public boolean isRetryProcessed() {
        return this.retryProcessed;
    }

    /**
     * Returns the Source Connection ID that arrived in the server's Retry packet, or {@code null}
     * when no Retry has been processed. The caller is expected to later verify the server's
     * {@code retry_source_connection_id} transport parameter against this value (RFC 9000 §7.3).
     */
    public byte[] getRetrySourceCid() {
        return this.retrySourceCid == null ? null : Arrays.copyOf(this.retrySourceCid, this.retrySourceCid.length);
    }

    /**
     * Processes the server's Initial response received by the client: extracts ServerHello and
     * derives Handshake-level keys.
     */
    public synchronized boolean processClientInitialResponse(QuicPacket.ParsedPacket parsed) throws Exception {
        if (this.recoveryStopped || this.longHeaderKeys.initialDiscarded() || ArrayUtils.isNotEmpty(parsed.token)) {
            return false;
        }
        if (this.state != QuicHandshakeState.HANDSHAKE || !this.clientMode) {
            return false;
        }

        if (!bindPeerInitialCid(parsed.scid)) {
            return false;
        }
        updateMaxInitialPacketNumber(parsed.packetNumber);
        receiveHandshakeFrames(parsed, LEVEL_INITIAL);
        // Initial retransmissions must not append ServerHello to the TLS transcript twice.
        if (this.longHeaderKeys.handshakeKeys(false) != null) {
            flushHandshakeOutput();
            return true;
        }

        if (!isSslEnabled()) {
            // In non-TLS mode, the server enters ESTABLISHED immediately after Initial.
            establish();
            if (this.printLog) {
                logger.info("[QUIC-HS] complete (client mode, non-TLS)");
            }
            return true;
        }

        boolean hasCrypto = QuicHandshakeCrypto.receive(this.initialCrypto, parsed.payload);
        if (hasCrypto) {
            this.clientVersionSelected = true;
            this.longHeaderKeys.discardAlternateInitialReadKeys();
        }
        byte[] serverHello = hasCrypto ? QuicHandshakeCrypto.readFlight(this.initialCrypto, 2) : null;
        if (serverHello == null) {
            flushHandshakeOutput();
            return false;
        }

        if (!this.tlsEngine.processServerHello(serverHello)) {
            logger.error("Failed to process ServerHello");
            return false;
        }

        discardEarlyWriteKeys();
        byte[] nextHello = this.tlsEngine.takeRetryClientHello();
        if (nextHello != null) {
            this.initialCrypto.consumeContiguous();
            sendHandshakeCrypto(LEVEL_INITIAL, nextHello);
            return true;
        }

        // Install Handshake-level keys from the TLS engine.
        this.longHeaderKeys.installHandshake(this.tlsEngine.getClientHandshakeKeys(), this.tlsEngine.getServerHandshakeKeys());
        this.initialCrypto.finish();
        flushHandshakeOutput();
        if (this.printLog) {
            logger.info("[QUIC-HS] client handshake keys installed, waiting for server Handshake");
        }
        return true;
    }

    // Packet receiving helpers.

    /**
     * Processes a server Handshake packet received by the client: extracts the server messages
     * and sends the client's Finished.
     */
    public synchronized boolean processClientHandshakeResponse(QuicPacket.ParsedPacket parsed) throws Exception {
        if (this.recoveryStopped) {
            return false;
        }
        if (this.state != QuicHandshakeState.HANDSHAKE || !this.clientMode) {
            return false;
        }

        updateMaxHandshakePacketNumber(parsed.packetNumber);
        receiveHandshakeFrames(parsed, LEVEL_HANDSHAKE);

        if (!isSslEnabled()) {
            // In non-TLS mode, Handshake packets should not be received in theory, so ignore them.
            return false;
        }

        boolean hasCrypto = QuicHandshakeCrypto.receive(this.handshakeCrypto, parsed.payload);
        if (hasCrypto && this.handshakeCrypto.isFinished()) {
            byte[] outstanding = this.sentPacketTracker.getProbePayload(LEVEL_HANDSHAKE);
            if (outstanding != null) {
                enqueueHandshake(LEVEL_HANDSHAKE, outstanding);
            }
            flushHandshakeOutput();
            return true;
        }

        byte[] hsData = hasCrypto ? (this.tlsEngine.isSessionResumed() ? QuicHandshakeCrypto.readFlight(this.handshakeCrypto, 8, 20) : QuicHandshakeCrypto.readFlight(this.handshakeCrypto, 8, -13, 11, 15, 20)) : null;
        if (hsData == null) {
            flushHandshakeOutput();
            return false;
        }

        if (!this.tlsEngine.processServerHandshakeMessages(hsData)) {
            logger.error("Failed to process server handshake messages");
            return false;
        }

        // Install 1-RTT application keys.
        installApplicationKeys();
        this.handshakeCrypto.finish();
        sendClientFinished();
        return true;
    }

    private void sendClientFinished() throws Exception {
        byte[] clientFinished = this.tlsEngine.clientHandshakeFlight();
        sendHandshakeCrypto(LEVEL_HANDSHAKE, clientFinished);

        if (this.printLog) {
            logger.info("[QUIC-HS] Client Finished sent, waiting for HANDSHAKE_DONE");
        }
    }

    /**
     * Processes a HANDSHAKE_DONE frame received by the client in a 1-RTT packet and switches the
     * handshake to ESTABLISHED.
     */
    public synchronized boolean processHandshakeDone() {
        if (this.recoveryStopped) {
            return false;
        }
        if (this.state != QuicHandshakeState.HANDSHAKE || !this.clientMode) {
            return false;
        }

        establish();
        stopRecovery();
        if (this.applicationKeys != null) {
            this.applicationKeys.confirmHandshake();
        }
        if (this.printLog) {
            logger.info("[QUIC-HS] complete (client mode, received HANDSHAKE_DONE)");
        }
        return true;
    }

    synchronized boolean requestKeyUpdate() throws IOException {
        if (!isSslEnabled()) {
            throw new UnsupportedOperationException("QUIC key updates require encryption");
        }
        if (this.applicationKeys == null) {
            return false;
        }

        try {
            boolean updated = this.applicationKeys.requestUpdate(this.sentPacketTracker.getApplicationProbeTimeout());
            if (updated) {
                logSendKeyUpdate();
            }
            return updated;
        } catch (Exception failure) {
            throw new IOException("Unable to derive the next QUIC packet protection keys", failure);
        }
    }

    // Internal helpers.

    /**
     * Builds a 1-RTT Short Header QUIC packet; when TLS is enabled it uses application keys for
     * encryption, otherwise it builds a raw packet directly.
     */
    public synchronized byte[] build1RttPacket(byte[] payload) throws Exception {
        return build1RttPacket(payload, applicationDestinationCid());
    }

    synchronized byte[] build1RttPacket(byte[] payload, byte[] destination) throws Exception {
        if (isSslEnabled()) {
            if (this.applicationKeys == null) {
                throw new IllegalStateException("Application keys not yet derived; handshake incomplete");
            }

            long pn = nextAppPacketNumber();
            int width = this.sentPacketTracker.encodedPacketNumberLength(QuicSentPacketTracker.APPLICATION, pn);
            long generation = this.applicationKeys.getWriteGeneration();
            byte[] packet = this.applicationKeys.encrypt(destination, pn, width, payload, this.sentPacketTracker.getApplicationProbeTimeout());
            if (generation != this.applicationKeys.getWriteGeneration()) {
                logSendKeyUpdate();
            }
            return packet;
        } else {
            return buildRaw1RttPacket(payload, destination);
        }
    }

    int minimumResetTriggerSize() {
        return 22 + this.localCid.length;
    }

    private byte[] padControlFrame(byte[] frame, int packetSize) {
        int payloadLength = packetSize - applicationPacketOverhead(applicationDestinationCid().length);
        return payloadLength > frame.length ? Arrays.copyOf(frame, payloadLength) : frame;
    }

    synchronized int applicationPacketSize(int payloadLength) {
        return applicationPacketSize(payloadLength, applicationDestinationCid().length);
    }

    synchronized int applicationPacketSize(int payloadLength, int cidLength) {
        int size = applicationPacketOverhead(cidLength) + payloadLength;
        return isSslEnabled() ? Math.max(21 + cidLength, size) : size;
    }

    synchronized int applicationPacketOverhead(int cidLength) {
        if (!isSslEnabled()) {
            return 2 + cidLength;
        }
        long pn = this.packetNumbers.next(LEVEL_APP);
        checkSendNumber(pn);
        int width = this.sentPacketTracker.encodedPacketNumberLength(QuicSentPacketTracker.APPLICATION, pn);
        return 1 + cidLength + width + QuicCrypto.GCM_TAG_LENGTH;
    }

    void setLocalSourceAddress(SocketAddress localSourceAddress) {
        this.localSourceAddress = localSourceAddress;
    }

    // IP_TOS belongs to the socket. Serialize the temporary marking with every
    // QUIC sender on the listener, including Retry, reset and terminal responses.
    synchronized int sendEct0Packet(DatagramChannel socket, byte[] packet, SocketAddress target) throws Exception {
        return sendEct0Packet(socket, packet, target, this.localSourceAddress);
    }

    synchronized int sendEct0Packet(DatagramChannel socket, byte[] packet, SocketAddress target, SocketAddress localSource) throws Exception {
        synchronized (socket) {
            int original;
            try {
                original = socket.getOption(StandardSocketOptions.IP_TOS);
                socket.setOption(StandardSocketOptions.IP_TOS, (original & ~3) | 2);
            } catch (UnsupportedOperationException | IOException failure) {
                return -1;
            }
            try {
                return sendPacket(socket, packet, target, localSource);
            } finally {
                socket.setOption(StandardSocketOptions.IP_TOS, original);
            }
        }
    }

    synchronized int sendPacket(byte[] packet, SocketAddress target) throws Exception {
        return sendPacket(this.udpChannel, packet, target);
    }

    synchronized int sendPacket(DatagramChannel socket, byte[] packet, SocketAddress target) throws Exception {
        return sendPacket(socket, packet, target, this.localSourceAddress);
    }

    synchronized int sendPacket(DatagramChannel socket, byte[] packet, SocketAddress target, SocketAddress localSource) throws Exception {
        if (this.packetNumbersExhausted) {
            throw new IllegalStateException("QUIC packet number space exhausted");
        }
        boolean limited = amplificationLimited();
        if (limited && packet.length > amplificationCredit()) {
            return 0;
        }

        ByteBuffer buf = ByteBuffer.wrap(packet);
        int sent = QuicDatagramWriter.send(socket, buf, target, localSource);
        if (sent > 0 && packet.length >= 6 && (packet[0] & 0x80) != 0 && (packet[5] & 255) == this.remoteCid.length && packet.length >= 6 + this.remoteCid.length && Arrays.equals(packet, 6, 6 + this.remoteCid.length, this.remoteCid, 0, this.remoteCid.length)) {
            this.lastSentHandshakeCid = this.remoteCid;
            this.lastSentHandshakeAddress = target == null ? this.remoteAddress : target;
        }
        if (limited && sent > 0) {
            this.sentHandshakeBytes += sent;
            updateHandshakeProbeBudget();
        }
        return sent;
    }

    /**
     * Sends a raw QUIC packet to the configured remote address over UDP and returns the number of
     * bytes actually sent.
     */
    int sendPacket(byte[] packet) throws Exception {
        return sendPacket(packet, this.remoteAddress);
    }

    void reportHandshakeFailure(Exception error) {
        int alert = QuicTlsAlertException.forHandshakeFailure(error);
        try {
            if (alert >= 0) {
                sendTlsAlert(alert);
            } else if (error instanceof QuicException transport && !isAborted()) {
                sendTransportClose(transport.getErrorCode(), QuicException.triggeringFrame(transport));
            }
        } catch (Exception closeFailure) {
            if (closeFailure != error) {
                error.addSuppressed(closeFailure);
            }
        }
    }

    void sendTlsAlert(int alert) throws Exception {
        sendTransportClose(QuicErrorCode.CRYPTO_ERROR_BASE + alert, QuicFrameType.CRYPTO);
    }

    synchronized void sendTransportClose(long code, long triggeringFrame) throws Exception {
        sendTransportClose(code, triggeringFrame, null);
    }

    synchronized boolean closeBeforeConfirmation(long code, long triggeringFrame, byte[] applicationClose) throws Exception {
        if (this.state != QuicHandshakeState.HANDSHAKE || this.applicationKeys == null) {
            return false;
        }
        if (applicationClose != null && applicationClose[0] == QuicFrameType.CONNECTION_CLOSE_APP) {
            code = QuicErrorCode.APPLICATION_ERROR;
            triggeringFrame = 0;
        }
        if (!sendTransportClose(code, triggeringFrame, applicationClose)) {
            throw new IOException("QUIC close could not be sent before handshake confirmation");
        }
        return true;
    }

    private boolean sendTransportClose(long code, long triggeringFrame, byte[] applicationClose) throws Exception {
        if (this.state == QuicHandshakeState.CLOSED) {
            return false;
        }

        long ptoMillis = this.sentPacketTracker.getHandshakeProbeTimeout();
        ArrayDeque<byte[]> flight = new ArrayDeque<>(3);
        this.state = QuicHandshakeState.CLOSED;
        try {
            byte[] close = concat(QuicVarInt.encode(QuicFrameType.CONNECTION_CLOSE), QuicVarInt.encode(code));
            close = concat(close, QuicVarInt.encode(triggeringFrame));
            close = concat(close, QuicVarInt.encode(0)); // No peer identity or certificate details on the wire.

            boolean sent = false;
            if (this.applicationKeys != null) {
                byte[] frame = applicationClose == null ? close : applicationClose;
                int minimumSize = minimumResetTriggerSize();
                boolean pad = applicationPacketSize(frame.length) < minimumSize && (!amplificationLimited() || amplificationCredit() >= minimumSize) && this.sentPacketTracker.fitsSendWindow(minimumSize, null);
                byte[] packet = build1RttPacket(pad ? padControlFrame(frame, minimumSize) : frame);
                sent = sendClosePacket(packet, flight);
                if (sent && pad) {
                    this.sentPacketTracker.onPacketSent(QuicSentPacketTracker.APPLICATION, getLastSndAppPacketNumber(), null, packet.length, false, true);
                }
            }
            byte[][] handshakeKeys = getSendKeys(QuicHandshakeState.HANDSHAKE);
            if (handshakeKeys != null) {
                sent |= sendLongHeaderClose(LEVEL_HANDSHAKE, close, handshakeKeys, flight);
            }
            // Before the server processes a Handshake packet the client might still lack ServerHello.
            if (!this.clientMode || handshakeKeys == null && this.applicationKeys == null) {
                byte[][] initialKeys = getSendKeys(QuicHandshakeState.INITIAL);
                if (initialKeys != null) {
                    sent |= sendLongHeaderClose(LEVEL_INITIAL, close, initialKeys, flight);
                }
            }
            return sent;
        } finally {
            if (!this.clientMode && isSslEnabled()) {
                byte[] repeat = flight.pollFirst();
                for (byte[] packet : flight) {
                    repeat = concat(repeat, packet);
                }
                this.terminalRoute = new TerminalRoute(this.quicVersion.getVersion(), this.localSourceAddress, this.remoteAddress, this.packetNumbersExhausted ? null : repeat, ptoMillis);
            }
            stopRecovery();
        }
    }

    private boolean sendLongHeaderClose(int level, byte[] close, byte[][] keys, ArrayDeque<byte[]> flight) throws Exception {
        checkHandshakeEncryption(level, true);
        long pn = level == LEVEL_INITIAL ? nextInitialPacketNumber() : nextHandshakePacketNumber();
        int minimumSize = this.clientMode && level == LEVEL_INITIAL ? QuicPathValidator.MIN_PATH_DATAGRAM : 0;
        int width = this.sentPacketTracker.encodedPacketNumberLength(level, pn);
        boolean padded = minimumSize > 0 && QuicPacket.protectedLongHeaderSize(QuicPacket.TYPE_INITIAL, this.remoteCid, this.localCid, this.initialToken, width, close.length, 0) < minimumSize;
        if (padded && !this.sentPacketTracker.fitsSendWindow(minimumSize, null)) {
            return false;
        }
        byte[] packet = buildProtectedHandshakePacket(level, pn, close, keys, minimumSize);
        boolean sent = sendClosePacket(packet, flight);
        if (sent && padded) {
            this.sentPacketTracker.onPacketSent(level, pn, null, packet.length, false, true);
        }
        return sent;
    }

    private boolean sendClosePacket(byte[] packet, ArrayDeque<byte[]> flight) throws Exception {
        boolean sent = sendPacket(packet) > 0;
        if (!this.clientMode) {
            // A later datagram can supply credit even when the first transmission was blocked.
            // Prepend each protected packet so the cached flight starts at the lowest available level.
            flight.addFirst(packet);
        }
        return sent;
    }

    synchronized boolean acceptsClientHandshakePacket(QuicPacket.ParsedPacket packet) {
        if (packet.packetType == QuicPacket.TYPE_INITIAL && ArrayUtils.isNotEmpty(packet.token)) {
            return false;
        }
        int version = packet.version;
        return acceptsPeerSourceCid(packet.scid) && (this.quicVersion.getVersion() == version || !this.clientVersionSelected && !this.longHeaderKeys.initialDiscarded() && this.tlsEngine != null && this.tlsEngine.offersCompatibleVersion() && QuicVersion.fromVersion(version) != null);
    }

    synchronized boolean admitProtectedClientHandshakePacket(byte[] data, int offset, QuicPacket.ParsedPacket parsed, int level) throws Exception {
        if (parsed.version == this.quicVersion.getVersion()) {
            return decryptLongHeaderPacket(data, offset, parsed, level) && admitHandshakePacket(level, parsed.packetNumber);
        }
        if (level != LEVEL_INITIAL || !acceptsClientHandshakePacket(parsed)) {
            return false;
        }
        QuicVersion alternate = QuicVersion.fromVersion(parsed.version);
        byte[] cid = this.retrySourceCid != null ? this.retrySourceCid : this.originalDcid;
        byte[][] keys = this.longHeaderKeys.alternateServerKeys(cid, alternate);
        if (!authenticateLongHeader(data, offset, parsed, keys, this.packetNumbers.largestReceived(LEVEL_INITIAL)) || !admitHandshakePacket(level, parsed.packetNumber)) {
            return false;
        }
        this.clientVersionSelected = true;
        this.quicVersion = alternate;
        this.tlsEngine.selectClientVersion(alternate);
        deriveInitialKeys(cid);
        return true;
    }

    /**
     * Decrypts a received Long Header packet using the keys for the given level.
     * @param data the raw packet byte array
     * @param offset the start offset within the data array
     * @param parsed the pre-parsed packet header structure
     * @param level the encryption level, either {@link #LEVEL_INITIAL} or {@link #LEVEL_HANDSHAKE}
     * @return {@code true} if decryption succeeds
     */
    public synchronized boolean decryptLongHeaderPacket(byte[] data, int offset, QuicPacket.ParsedPacket parsed, int level) throws QuicException {
        if (!isSslEnabled()) {
            return true; // Encryption is not enabled.
        }

        QuicHandshakeState hsLevel = levelToState(level);
        byte[][] recvKeys = getRecvKeys(hsLevel);
        if (parsed.version != this.quicVersion.getVersion()) {
            recvKeys = level == LEVEL_INITIAL && parsed.version == this.firstVersion.getVersion() ? this.longHeaderKeys.originalClientKeys() : null;
        }
        if (recvKeys == null) {
            return false;
        }
        long largestPn = (hsLevel == QuicHandshakeState.INITIAL) ? this.packetNumbers.largestReceived(LEVEL_INITIAL) : this.packetNumbers.largestReceived(LEVEL_HANDSHAKE);
        return authenticateLongHeader(data, offset, parsed, recvKeys, largestPn);
    }

    private boolean authenticateLongHeader(byte[] data, int offset, QuicPacket.ParsedPacket parsed, byte[][] recvKeys, long largestPn) throws QuicException {
        this.aeadUsage.check();
        QuicCipher cipher = parsed.packetType == QuicPacket.TYPE_INITIAL ? QuicCipher.TLS_AES_128_GCM_SHA256 : negotiatedCipher();
        boolean ok = QuicPacket.decryptLongHeaderPacket(data, offset, parsed, recvKeys[0], recvKeys[1], recvKeys[2], cipher, Math.max(largestPn, 0));
        if (!ok) {
            this.aeadUsage.failed();
            logger.error("decryptLongHeaderPacket: AEAD failed for packet type=" + parsed.packetType + " offset=" + offset + " pn=" + parsed.packetNumber);
        } else if ((data[offset] & 0x0c) != 0) {
            // Check protected reserved bits only after authenticating the complete packet.
            throw new QuicException(QuicErrorCode.PROTOCOL_VIOLATION, "Non-zero reserved bits in long header");
        }
        return ok;
    }

    synchronized boolean decryptEarlyPacket(byte[] data, int offset, QuicPacket.ParsedPacket packet) throws QuicException {
        byte[][] keys = this.tlsEngine == null ? null : this.tlsEngine.earlyReadKeys();
        if (keys == null || packet.packetType != QuicPacket.TYPE_0RTT || !acceptsServerHandshakePacket(packet) || !authenticateLongHeader(data, offset, packet, keys, this.packetNumbers.largestReceived(LEVEL_APP))) {
            return false;
        }
        updateMaxAppPacketNumber(packet.packetNumber);
        return true;
    }

    synchronized void deferEarlyPacket(byte[] data, int offset, QuicPacket.ParsedPacket packet) throws QuicException {
        if (!decryptEarlyPacket(data, offset, packet)) {
            return;
        }
        this.earlyPackets.offer(packet.packetNumber, packet.payload.length, packet);
    }

    synchronized int bufferedEarlyPacketCount() {
        return this.earlyPackets.size();
    }

    synchronized QuicPacket.ParsedPacket[] takeEarlyPackets() {
        return this.earlyPackets.drain(QuicPacket.ParsedPacket[]::new);
    }

    synchronized boolean admitHandshakePacket(int level, long pn) {
        QuicAckTracker tracker = this.handshakeAcks[level];
        return tracker != null && tracker.admit(pn);
    }

    /**
     * Decrypts a received Short Header (1-RTT) packet.
     * @param data the raw packet byte array
     * @param offset the start offset within the data array
     * @param length the packet length
     * @return the decrypted parse result, or {@code null} if decryption fails
     */
    public synchronized QuicPacket.ParsedPacket decrypt1RttPacket(byte[] data, int offset, int length) throws Exception {
        if (!isSslEnabled()) {
            return QuicPacket.parseRawShortHeader(data, this.localCid.length);
        }
        if (this.applicationKeys == null) {
            return null;
        }

        long previousRead = this.applicationKeys.getReadGeneration();
        long previousWrite = this.applicationKeys.getWriteGeneration();
        var packet = this.applicationKeys.decrypt(data, offset, length, this.localCid.length, this.packetNumbers.largestReceived(LEVEL_APP), this.sentPacketTracker.getApplicationProbeTimeout());
        if (previousRead != this.applicationKeys.getReadGeneration()) {
            logger.info("[QUIC] receive keys updated, peer=" + this.remoteAddress + ", generation=" + this.applicationKeys.getReadGeneration());
        }
        if (previousWrite != this.applicationKeys.getWriteGeneration()) {
            logSendKeyUpdate();
        }
        if (packet != null && this.tlsEngine != null) {
            this.tlsEngine.discardEarlyReadKeys();
        }
        return packet;
    }

    /**
     * Builds a raw unencrypted 1-RTT short-header packet for non-TLS mode.
     */
    private byte[] buildRaw1RttPacket(byte[] payload, byte[] destination) {
        long pn = nextAppPacketNumber();
        byte[] packet = new byte[2 + destination.length + payload.length];
        packet[0] = 0x40;
        System.arraycopy(destination, 0, packet, 1, destination.length);
        int pos = 1 + destination.length;
        packet[pos++] = (byte) pn;
        System.arraycopy(payload, 0, packet, pos, payload.length);
        return packet;
    }

    /**
     * Builds {@link QuicInitConfigData} from peer transport parameters extracted during the TLS
     * handshake; falls back to local soConfig defaults when no negotiated result is available.
     * <p>
     * This method also performs RFC 9000 §7.3 / §18.2 receive-side validation and records any
     * violation into the peer transport parameters;
     * callers must consult {@link #getPeerTransportParamError()} after invocation and close the
     * connection with the returned error code on violation.
     */
    public QuicInitConfigData buildInitConfigData(SocketAddress localAddr, SocketAddress remoteAddr) {
        QuicInitConfigData data = this.pendingServerConfig != null ? this.pendingServerConfig : readPeerConfig(remoteAddr);
        this.pendingServerConfig = null;
        data.setLocalAddr(localAddr);
        data.setRemoteAddr(remoteAddr);
        return data;
    }

    private QuicInitConfigData readPeerConfig(SocketAddress remoteAddr) {
        byte[] peerParams = this.tlsEngine == null ? null : this.tlsEngine.getPeerTransportParams();
        return readPeerConfig(remoteAddr, peerParams, this.originalDcid, this.remoteCid);
    }

    QuicInitConfigData readPeerConfig(SocketAddress remoteAddr, byte[] peerParams, byte[] expectedOriginalDcid, byte[] expectedScid) {
        QuicInitConfigData data = this.peerParameters.read(remoteAddr, peerParams, this.clientMode, this.soConfig, expectedOriginalDcid, expectedScid, this.retryProcessed, this.retrySourceCid);
        if (peerParams != null && this.peerParameters.getPeerTransportParamError() == 0) {
            this.idleTimer.setPeerTimeout(data.getPeerMaxIdleTimeout());
        } else if (this.peerParameters.getPeerTransportParamError() != 0 && this.printLog) {
            logger.info("[QUIC-HS] transport parameter violation (0x" + Long.toHexString(getPeerTransportParamError()) + "): " + getPeerTransportParamErrorReason());
        }
        return data;
    }

    long peerAckDelayMicros(QuicAckFrame ack) {
        return this.peerParameters.peerAckDelayMicros(ack, isEstablished());
    }

    long getPeerTransportParamError() {
        return this.peerParameters.getPeerTransportParamError();
    }

    String getPeerTransportParamErrorReason() {
        return this.peerParameters.getPeerTransportParamErrorReason();
    }

    int getPeerAckDelayExponent() {
        return this.peerParameters.getPeerAckDelayExponent();
    }

    long getPeerMaxAckDelay() {
        return this.peerParameters.getPeerMaxAckDelay();
    }

    long getPeerActiveConnectionIdLimit() {
        return this.peerParameters.getPeerActiveConnectionIdLimit();
    }

    boolean isPeerDisableActiveMigration() {
        return this.peerParameters.isPeerDisableActiveMigration();
    }

    byte[] getPeerStatelessResetToken() {
        return this.peerParameters.getPeerStatelessResetToken();
    }

    /** The negotiated AEAD; paths before the TLS engine exists always run on the AES-128 baseline. */
    private net.hasor.neta.channel.transport.quic.crypto.QuicCipher negotiatedCipher() {
        return this.tlsEngine != null ? this.tlsEngine.negotiatedCipher() : net.hasor.neta.channel.transport.quic.crypto.QuicCipher.TLS_AES_128_GCM_SHA256;
    }

    private void installApplicationKeys() throws Exception {
        byte[] client = this.tlsEngine.getClientAppTrafficSecret();
        byte[] server = this.tlsEngine.getServerAppTrafficSecret();
        this.applicationKeys = new QuicApplicationKeys(this.quicVersion, this.clientMode ? server : client, this.clientMode ? client : server, System::nanoTime, this.aeadUsage, negotiatedCipher());
        this.tlsEngine.discardApplicationKeys();
    }

    synchronized long encryptedHandshakePacketCount(int level) {
        return this.encryptedHandshakePackets[level];
    }

    synchronized boolean retainsClientInitial() {
        return this.pendingClientHello != null || this.initialToken != null;
    }

    synchronized long handshakePacingDelayNanos() {
        return this.packetWriter.pacingDelayNanos();
    }

    void checkHandshakeEncryption(int level, boolean close) throws QuicException {
        this.aeadUsage.check();
        long maximum = this.handshakeEncryptionLimit - (close ? 0 : 1);
        if (this.encryptedHandshakePackets[level] >= maximum) {
            throw new QuicException(QuicErrorCode.AEAD_LIMIT_REACHED, "Handshake encryption limit reached");
        }
    }

    synchronized void applicationPacketSent(long pn, byte[] ackFrame) {
        if (this.applicationKeys != null) {
            this.applicationKeys.sent(pn, ackFrame);
        }
    }

    synchronized void applicationPacketAcknowledged(long pn) {
        if (this.applicationKeys != null && this.applicationKeys.acknowledged(pn) && this.applicationKeys.getWriteGeneration() > 0) {
            logger.info("[QUIC] send key update acknowledged, peer=" + this.remoteAddress + ", generation=" + this.applicationKeys.getWriteGeneration());
        }
    }

    private void logSendKeyUpdate() {
        logger.info("[QUIC] send keys updated, peer=" + this.remoteAddress + ", generation=" + this.applicationKeys.getWriteGeneration());
    }

    QuicApplicationKeys applicationKeys() {
        return this.applicationKeys;
    }

    synchronized void exhaustIntegrityBudget() {
        this.aeadUsage.exhaust();
    }

    synchronized long applicationKeyExpiryDelay() {
        return this.applicationKeys == null ? Long.MAX_VALUE : this.applicationKeys.expiryDelayMillis();
    }

    synchronized byte[] takePendingHandshakeDone() {
        byte[] frame = this.pendingHandshakeDone;
        this.pendingHandshakeDone = null;
        return frame;
    }

    synchronized void destroyApplicationKeys() {
        this.pendingHandshakeDone = null;
        this.earlyPackets.clear();
        if (this.tlsEngine != null) {
            this.tlsEngine.discardEarlyReadKeys();
            this.tlsEngine.destroyResumptionSecret();
        }
        if (this.applicationKeys != null) {
            this.applicationKeys.destroy();
        }
    }

    synchronized byte[] issueNewSessionTicket(QuicTicketDecision ticketDecision) throws Exception {
        return this.tlsEngine == null ? null : this.tlsEngine.issueNewSessionTicket(ticketDecision);
    }

    synchronized void acceptNewSessionTicket(byte[] body) throws Exception {
        if (this.tlsEngine != null && this.remoteAddress instanceof InetSocketAddress peer) {
            this.tlsEngine.acceptNewSessionTicket(body, peer.getPort());
        }
    }

    /** Detects peer termination before delivering CRYPTO bytes from an Initial/Handshake packet. */
    synchronized void checkPeerClose(byte[] payload) throws QuicException {
        checkHandshakeFrames(payload, -1, 0);
    }

    private boolean checkHandshakeFrames(byte[] payload, int level, long receivedAt) throws QuicException {
        return QuicHandshakeFrames.read(payload, isSslEnabled(), frame -> {
            if (level >= 0) {
                receiveHandshakeAck(level, receivedAt, frame);
            }
        }, this::peerClosedHandshake);
    }

    private void receiveHandshakeAck(int level, long receivedAt, QuicAckFrame frame) throws QuicException {
        long delayUs = level == LEVEL_INITIAL ? 0 : peerAckDelayMicros(frame);
        QuicSentPacketTracker.AckResult ack = this.sentPacketTracker.onAckReceivedAt(level, frame.getRanges(), frame, true, delayUs, TimeUnit.NANOSECONDS.toMillis(receivedAt));
        this.handshakeAcks[level].confirmAcks(frame.getRanges());
        if (!ack.ackedPayloads.isEmpty()) {
            this.handshakeFlight.acknowledge(level, ack.ackedPayloads);
        }
        for (byte[] lost : ack.lostPayloads) {
            enqueueHandshake(level, lost);
        }
    }

    private void peerClosedHandshake() {
        if (!this.clientMode && isSslEnabled()) {
            this.terminalRoute = new TerminalRoute(this.quicVersion.getVersion(), this.remoteAddress, null, this.sentPacketTracker.getHandshakeProbeTimeout());
        }
        this.state = QuicHandshakeState.CLOSED;
        stopRecovery();
    }
}
