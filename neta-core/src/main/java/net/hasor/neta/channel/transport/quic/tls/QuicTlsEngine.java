/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic.tls;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.security.SignatureException;
import java.security.cert.X509Certificate;
import java.util.*;
import net.hasor.cobble.ArrayUtils;
import net.hasor.cobble.CollectionUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.channel.SoChannel;
import net.hasor.neta.channel.transport.quic.*;
import net.hasor.neta.channel.transport.quic.crypto.QuicCipher;
import net.hasor.neta.channel.transport.quic.crypto.QuicCrypto;
import net.hasor.neta.channel.transport.quic.parameter.QuicLocalTransportParameters;
import net.hasor.neta.channel.transport.quic.parameter.QuicTransportParameterReader;
import net.hasor.neta.channel.transport.quic.parameter.QuicVersionInformation;
import net.hasor.neta.codec.ssl.SslCertConfig;
import net.hasor.neta.codec.ssl.SslCertHelper;
import net.hasor.neta.codec.ssl.SslProtocol;
import static net.hasor.neta.channel.transport.quic.tls.QuicTlsCertificate.*;
import static net.hasor.neta.channel.transport.quic.tls.QuicTlsHandshakeEncoding.*;
import static net.hasor.neta.channel.transport.quic.tls.QuicTlsHelloExtensions.*;
import static net.hasor.neta.channel.transport.quic.tls.QuicTlsKeyExchange.GROUP_SECP256R1;
import static net.hasor.neta.channel.transport.quic.tls.QuicTlsKeyExchange.GROUP_X25519;
import static net.hasor.neta.channel.transport.quic.tls.QuicTlsKeySchedule.eraseKeys;
import static net.hasor.neta.channel.transport.quic.tls.QuicTlsKeySchedule.eraseSecret;

/**
 * Minimal pure-Java TLS 1.3 engine for QUIC, following RFC 8446 and RFC 9001, supporting both
 * client and server roles with X25519/P-256 key exchange and AES-128-GCM or ChaCha20-Poly1305 protection.
 * @author 赵永春 (zyc@hasor.net)
 */
public class QuicTlsEngine {
    private static final Logger                       logger                         = Logger.getLogger(QuicTlsEngine.class);
    // ── TLS Constants ──────────────────────────────────────────────────
    private static final int                          TLS_VERSION_12                 = 0x0303; // legacy
    // Handshake types
    private static final int                          HT_SERVER_HELLO                = 0x02;
    private static final int                          HT_FINISHED                    = 0x14;
    private static final byte[]                       HELLO_RETRY_RANDOM             = HexFormat.of().parseHex("cf21ad74e59a6111be1d8c021e65b891c2a211167abb8c5e079e09e2c8a8339c");
    // Named groups
    // Signature algorithms
    private static final int                          SIG_RSA_PKCS1_SHA256           = 0x0401; // Certificate signatures only.
    private static final byte[]                       SIGNATURE_ALGORITHMS_EXTENSION = { (byte) (EXT_SIGNATURE_ALGORITHMS >> 8), (byte) EXT_SIGNATURE_ALGORITHMS, 0, 8, 0, 6, (byte) (SIG_RSA_PSS_RSAE_SHA256 >> 8), (byte) SIG_RSA_PSS_RSAE_SHA256, (byte) (SIG_ECDSA_SECP256R1_SHA256 >> 8), (byte) SIG_ECDSA_SECP256R1_SHA256, (byte) (SIG_RSA_PKCS1_SHA256 >> 8), (byte) SIG_RSA_PKCS1_SHA256 };
    // ── State ──────────────────────────────────────────────────────────
    private final        List<QuicCipher>             enabledCiphers;
    private              QuicCipher                   negotiatedCipher               = QuicCipher.TLS_AES_128_GCM_SHA256;
    private final        QuicTlsIdentity              identity;
    private final        QuicLocalTransportParameters localParameters;
    private final        SslCertConfig                sslCertConfig;
    private final        SoChannel<?>                 channel;
    private              QuicVersion                  quicVersion;
    private final        int                          originalVersion;
    // PSKs authenticate the new connection's first flight, before a compatible version switch.
    private final        int                          firstFlightVersion;
    // ── Client mode state ──────────────────────────────────────────────
    private final        boolean                      clientMode;
    // TLS handshake state
    private              byte[]                       clientRandom;
    private              byte[]                       serverRandom;
    private final        QuicTlsKeyExchange           keyExchange                    = new QuicTlsKeyExchange();
    private              byte[]                       peerQuicTransportParams;
    private              List<String>                 peerAlpnProtocols; // parsed from ClientHello EXT_ALPN
    private              List<String>                 offeredAlpnProtocols           = List.of();
    private              String                       negotiatedAlpn;    // result of ALPN negotiation
    private              String                       peerSniHost;       // server_name from ClientHello SNI extension
    // Generated during handshake
    private final        QuicTlsKeySchedule           keySchedule                    = new QuicTlsKeySchedule();
    private              byte[]                       sharedSecret;
    private              QuicResumptionCache.Session  resumptionSession;
    private              byte[]                       resumptionPsk;
    private              boolean                      sessionResumed;
    private              boolean                      peerOffersPskDhe;
    private              int                          selectedPskIdentity;
    private              QuicTicketPolicy             ticketPolicy;
    private              TicketContextFactory         ticketContexts;
    private              byte[][]                     earlyReadKeys;
    private              int                          resumptionPeerPort;
    private              int                          resumptionLocalPort;
    private              QuicResumptionCache          serverResumptionCache;
    // Transcript hash (incremental SHA-256)
    private              MessageDigest                transcriptHash;
    // Generated TLS messages
    private              byte[]                       retryClientHello;
    private final        QuicTlsHelloRetry            helloRetry                     = new QuicTlsHelloRetry();
    private              boolean                      helloRetried;
    private              int                          requestedGroup;
    private              byte[]                       serverHelloMsg;
    // CID transport parameters required by RFC 9000 §7.3.
    private              byte[]                       sourceConnectionId;       // The server or client localCid, corresponding to initial_source_connection_id.
    private              byte[]                       originalDestinationCid;   // Original DCID from the client's first Initial, used only by the server.
    private              byte[]                       retrySourceConnectionId;
    private              byte[]                       encryptedExtensionsMsg;
    private              byte[]                       certificateMsg;
    private              byte[]                       certificateVerifyMsg;
    private              byte[]                       serverFinishedMsg;
    private              byte[]                       clientAuthenticationFlight;
    private              byte[]                       clientFinishedMsg;        // client mode: the generated client Finished
    private              byte[]                       certificateRequestMsg;
    private final        String                       peerHost;
    private final        String                       clientSniHost;

    public QuicTlsEngine(SslCertConfig certConfig, QuicLocalTransportParameters localParameters, SoChannel<?> channel, boolean clientMode, String peerHost, QuicVersion version, int originalVersion, QuicTlsCredentials credentials) throws GeneralSecurityException {
        checkSslConfig(certConfig);
        this.sslCertConfig = (certConfig != null) ? certConfig : new SslCertConfig();
        this.enabledCiphers = enabledCiphers(this.sslCertConfig.getCiphers());
        this.localParameters = localParameters;
        this.channel = channel;
        this.quicVersion = version;
        this.originalVersion = originalVersion;
        this.firstFlightVersion = version.getVersion();
        this.clientMode = clientMode;
        this.peerHost = clientMode ? SslCertHelper.resolvePeerHost(this.sslCertConfig, peerHost) : null;
        this.clientSniHost = clientMode ? SslCertHelper.resolveClientSni(this.sslCertConfig, this.peerHost) : null;
        this.identity = new QuicTlsIdentity(this.sslCertConfig, credentials, clientMode, this.peerHost);
    }

    private static List<QuicCipher> enabledCiphers(String[] configured) throws GeneralSecurityException {
        if (configured == null || configured.length == 0) {
            return List.of(QuicCipher.values());
        }

        List<QuicCipher> enabled = new ArrayList<>();
        for (String name : configured) {
            QuicCipher match = null;
            for (QuicCipher cipher : QuicCipher.values()) {
                if (StringUtils.equalsIgnoreCase(cipher.name(), name)) {
                    match = cipher;
                    break;
                }
            }
            if (match == null) {
                throw new GeneralSecurityException("Unsupported QUIC cipher suite: " + name);
            }
            if (!enabled.contains(match)) {
                enabled.add(match);
            }
        }
        return List.copyOf(enabled);
    }

    public static void checkSslContext(SslCertConfig config) throws GeneralSecurityException {
        if (config != null && config.getSslContext() != null) {
            throw new GeneralSecurityException("The configured SSLContext does not expose QUIC traffic secrets. " + "Configure QUIC with the key and trust material on SslCertConfig.");
        }
    }

    /** Validates the TLS settings before starting a QUIC listener or handshake. */
    public static void checkSslConfig(SslCertConfig config) throws GeneralSecurityException {
        checkSslContext(config);
        String[] protocols = config == null ? null : config.getProtocols();
        if (protocols != null && Arrays.stream(protocols).noneMatch(protocol -> StringUtils.equalsIgnoreCase(SslProtocol.TLS_v1_3, protocol))) {
            throw new GeneralSecurityException("QUIC requires TLSv1.3 in the enabled TLS protocols");
        }
    }

    // ── Public API ─────────────────────────────────────────────────────

    // ── Getters for derived keys ───────────────────────────────────────

    public boolean offersCompatibleVersion() {
        // After an incompatible restart, offer only the version selected from the VN packet.
        return this.clientMode && this.originalVersion == 0;
    }

    public void selectClientVersion(QuicVersion negotiated) {
        this.quicVersion = negotiated;
    }

    public QuicVersion negotiatedVersion() {
        return this.quicVersion;
    }

    /**
     * Processes a TLS ClientHello from a QUIC CRYPTO frame; returns true if parsing succeeds and
     * server response messages have been generated.
     */
    public boolean processClientHello(byte[] clientHello) throws Exception {
        try {
            return processClientHelloMessage(clientHello);
        } catch (Exception | Error failure) {
            discardEphemeralSecrets();
            discardOfferedResumption();
            throw failure;
        } finally {
            this.identity.setServerSelectionAuthorities(null);
        }
    }

    private boolean processClientHelloMessage(byte[] clientHello) throws Exception {
        if (!this.helloRetried) {
            this.transcriptHash = MessageDigest.getInstance("SHA-256");
        }

        // Parse ClientHello.
        BitSet offeredSignatures = new BitSet();
        BitSet certificateSignatures = new BitSet();
        if (!parseClientHello(clientHello, offeredSignatures, certificateSignatures)) {
            return false;
        }

        if (this.helloRetried) {
            this.helloRetry.verify(clientHello, this.resumptionSession);
        } else {
            this.quicVersion = QuicVersionInformation.selectServerVersion(this.peerQuicTransportParams, this.quicVersion, this.localParameters.getPreferredVersion());
        }

        if (certificateSignatures.isEmpty()) {
            certificateSignatures = offeredSignatures;
        }
        selectServerPsk(clientHello, offeredSignatures, certificateSignatures);
        if (!this.sessionResumed && offeredSignatures.isEmpty()) {
            throw new QuicTlsAlertException(109, "Certificate authentication requires signature_algorithms");
        }
        int signatureScheme = this.sessionResumed ? -1 : this.identity.selectRequiredServerCredential(this.peerSniHost, offeredSignatures, certificateSignatures);

        // Add ClientHello to the transcript.
        transcriptHash.update(clientHello);

        if (!this.keyExchange.hasPeerShare()) {
            this.keyExchange.selectGroup(this.requestedGroup);
            this.serverRandom = HELLO_RETRY_RANDOM;
            this.serverHelloMsg = buildServerHello();
            this.helloRetry.rememberParameters(clientHello);
            addHelloRetryToTranscript(this.serverHelloMsg);
            this.helloRetried = true;
            return true;
        }

        try {
            if (this.keyExchange.hasPeerX25519Share()) {
                this.keyExchange.generateX25519(generateX25519Scalar());
            } else {
                this.keyExchange.generateP256(new SecureRandom());
            }
            this.sharedSecret = this.keyExchange.sharedSecret();
            this.serverRandom = new byte[32];
            new SecureRandom().nextBytes(serverRandom);
            // P-256's public key is still needed to encode ServerHello.
            this.serverHelloMsg = buildServerHello();
            transcriptHash.update(serverHelloMsg);
            deriveHandshakeSecrets();
        } finally {
            discardEphemeralSecrets();
        }

        // Generate EncryptedExtensions.
        this.encryptedExtensionsMsg = buildEncryptedExtensions();
        transcriptHash.update(encryptedExtensionsMsg);

        if (requestsClientCertificate()) {
            this.certificateRequestMsg = wrapHandshakeMessage(13, ClientCertificateRequest.encode(SIGNATURE_ALGORITHMS_EXTENSION, this.identity.acceptedIssuers()));
            transcriptHash.update(this.certificateRequestMsg);
        }

        if (!this.sessionResumed) {
            this.certificateMsg = this.identity.buildCertificate();
            transcriptHash.update(certificateMsg);
            byte[] transcriptSoFar = ((MessageDigest) transcriptHash.clone()).digest();
            this.certificateVerifyMsg = buildCertificateVerify(transcriptSoFar, signatureScheme, this.identity.signingKey(), !this.clientMode);
            transcriptHash.update(certificateVerifyMsg);
        }

        // Generate Finished.
        byte[] transcriptBeforeFinished = ((MessageDigest) transcriptHash.clone()).digest();
        this.serverFinishedMsg = buildFinished(false, transcriptBeforeFinished);
        transcriptHash.update(serverFinishedMsg);

        // Derive application traffic secrets.
        deriveApplicationSecrets();

        return true;
    }

    public void verifyClientFinished(byte[] message) throws Exception {
        int offset = 0;
        if (requestsClientCertificate()) {
            byte[] certificate = handshakeMessage(message, offset, HT_CERTIFICATE);
            this.identity.setPeerCertChain(parseCertificateMessage(certificate, true));
            this.transcriptHash.update(certificate);
            offset += certificate.length;
            if (this.identity.peerCertChain().length == 0) {
                if (this.identity.requiresClientCertificate()) {
                    throw new QuicTlsAlertException(116, "A client certificate is required");
                }
            } else {
                byte[] verify = handshakeMessage(message, offset, HT_CERTIFICATE_VERIFY);
                authenticateCertificateVerify(verify);
                offset += verify.length;
                this.identity.authenticateClient();
            }
        }
        verifyPeerFinished(message, offset, true);
        deriveResumptionMaster();
    }

    public boolean requestsClientCertificate() {
        return this.identity.requestsClientCertificate() && !this.sessionResumed;
    }

    private static byte[] handshakeMessage(byte[] flight, int offset, int expectedType) throws QuicTlsAlertException {
        if (flight == null || flight.length - offset < 4 || (flight[offset] & 255) != expectedType) {
            throw new QuicTlsAlertException(10, "Expected TLS handshake message " + expectedType);
        }
        int length = (flight[offset + 1] & 255) << 16 | (flight[offset + 2] & 255) << 8 | (flight[offset + 3] & 255);
        if (length > flight.length - offset - 4) {
            throw new QuicTlsAlertException(50, "Truncated TLS handshake message");
        }
        return Arrays.copyOfRange(flight, offset, offset + 4 + length);
    }

    /**
     * Returns TLS message bytes from Initial through ServerHello, used to wrap the CRYPTO frame
     * carried in an Initial packet.
     */
    public byte[] getServerHelloBytes() {
        return serverHelloMsg;
    }

    /**
     * Returns the concatenated encrypted handshake messages, i.e. EE + Cert + CertVerify + Finished,
     * for building CRYPTO frames.
     */
    public byte[] getHandshakeBytes() {
        if (this.encryptedExtensionsMsg == null) {
            return new byte[0];
        }
        int requestLength = this.certificateRequestMsg == null ? 0 : this.certificateRequestMsg.length;
        int certificateLength = this.certificateMsg == null ? 0 : this.certificateMsg.length + this.certificateVerifyMsg.length;
        ByteBuffer flight = ByteBuffer.allocate(this.encryptedExtensionsMsg.length + requestLength + certificateLength + this.serverFinishedMsg.length);
        flight.put(this.encryptedExtensionsMsg);
        if (requestLength != 0) {
            flight.put(this.certificateRequestMsg);
        }
        if (this.certificateMsg != null) {
            flight.put(this.certificateMsg).put(this.certificateVerifyMsg);
        }
        return flight.put(this.serverFinishedMsg).array();
    }

    /** RFC 8446 Section 2: the AEAD selected in the handshake; drives packet protection. */
    public QuicCipher negotiatedCipher() {
        return this.negotiatedCipher;
    }

    public byte[][] getClientHandshakeKeys() {
        return this.keySchedule.clientHandshakeKeys();
    }

    public byte[][] getServerHandshakeKeys() {
        return this.keySchedule.serverHandshakeKeys();
    }

    /**
     * Returns the {@code client_application_traffic_secret_0} established after the TLS handshake
     * (TLS 1.3 §7.1). This is the initial secret used as the seed for RFC 9001 §6.1 Key Update
     * HKDF chains; {@code null} until {@link #deriveApplicationSecrets()} has completed.
     */
    public byte[] getClientAppTrafficSecret() {
        return this.keySchedule.clientAppTrafficSecret();
    }

    /**
     * Returns the {@code server_application_traffic_secret_0} established after the TLS handshake
     * (TLS 1.3 §7.1). This is the initial secret used as the seed for RFC 9001 §6.1 Key Update
     * HKDF chains; {@code null} until {@link #deriveApplicationSecrets()} has completed.
     */
    public byte[] getServerAppTrafficSecret() {
        return this.keySchedule.serverAppTrafficSecret();
    }

    public void configureTicketPolicy(QuicTicketPolicy policy, TicketContextFactory contexts) {
        this.ticketPolicy = policy;
        this.ticketContexts = contexts;
    }

    @FunctionalInterface
    public interface TicketContextFactory {
        QuicTicketContext create(QuicVersion version, String applicationProtocol, String serverName);
    }

    private QuicTicketContext ticketContext(String alpn) {
        return this.ticketContexts.create(this.quicVersion, alpn, this.peerSniHost);
    }

    private boolean acceptsEarlyData(QuicResumptionCache.Session session) {
        try {
            if (this.ticketPolicy == null) {
                return this.clientMode;
            }
            QuicTicketContext context = ticketContext(session.alpn);
            return this.ticketPolicy.decideTicket(context).isAllowed() && this.ticketPolicy.acceptRemoteTicket(context, session.ticketSnapshot());
        } catch (RuntimeException failure) {
            logger.warn("Early data policy failed; declining early data", failure);
            return false;
        }
    }

    /** Captures the application policy before accept callbacks can change the connection. */
    public QuicTicketDecision decideNewSessionTicket() {
        if (this.clientMode || !this.keySchedule.hasResumptionSecret() || this.serverResumptionCache == null || !this.peerOffersPskDhe || this.ticketPolicy == null) {
            return QuicTicketDecision.REJECT;
        }

        try {
            return Objects.requireNonNull(this.ticketPolicy.decideTicket(ticketContext(this.negotiatedAlpn)), "ticket decision");
        } catch (RuntimeException failure) {
            logger.warn("Could not decide early data policy; issuing a resumption-only ticket", failure);
            return QuicTicketDecision.REJECT;
        }
    }

    private java.util.function.Predicate<java.util.Map<Integer, Long>> clientEarlyData;
    private String                                                     offeredEarlyAlpn;
    private QuicCipher                                                 offeredEarlyCipher;
    private java.util.Map<Integer, Long>                               offeredEarlyLimits;
    private boolean                                                    acceptedClientEarlyData;

    public void offerEarlyData(java.util.function.Predicate<java.util.Map<Integer, Long>> data) {
        this.clientEarlyData = data;
    }

    public boolean acceptedClientEarlyData() {
        return this.acceptedClientEarlyData;
    }

    public QuicCipher clientEarlyCipher() {
        return this.offeredEarlyCipher;
    }

    public byte[][] clientEarlyWriteKeys(byte[] hello) throws Exception {
        if (this.offeredEarlyAlpn == null) {
            return null;
        }
        byte[] traffic = QuicResumptionSecrets.clientEarlyTraffic(this.resumptionPsk, QuicCrypto.sha256(hello));
        try {
            return QuicCrypto.derivePacketKeys(traffic, this.quicVersion, this.offeredEarlyCipher);
        } finally {
            eraseSecret(traffic);
        }
    }

    public byte[][] earlyReadKeys() {
        return this.earlyReadKeys;
    }

    public void discardEarlyReadKeys() {
        eraseKeys(this.earlyReadKeys);
        this.earlyReadKeys = null;
    }

    public void discardHandshakeKeys() {
        this.keySchedule.discardHandshakeKeys();
        if (this.transcriptHash != null) {
            this.transcriptHash.reset();
            this.transcriptHash = null;
        }
        this.helloRetry.clearClientHello();
        this.helloRetry.clearParameters();
        this.retryClientHello = null;
        this.serverHelloMsg = null;
        this.encryptedExtensionsMsg = null;
        this.certificateRequestMsg = null;
        this.certificateMsg = null;
        this.certificateVerifyMsg = null;
        this.serverFinishedMsg = null;
        this.clientFinishedMsg = null;
        this.clientAuthenticationFlight = null;
    }

    byte[] generateX25519Scalar() {
        return QuicCrypto.x25519GenScalar();
    }

    boolean hasX25519Scalar() {
        return this.keyExchange.hasX25519Scalar();
    }

    private void discardEphemeralSecrets() {
        eraseSecret(this.sharedSecret);
        this.sharedSecret = null;
        this.keyExchange.discardPrivateKeys();
    }

    public void discardApplicationKeys() {
        discardEphemeralSecrets();
        this.keySchedule.discardApplicationKeys();
    }

    /**
     * Returns a copy of the raw QUIC transport parameters received from the peer from the
     * quic_transport_parameters TLS extension; may be null.
     */
    public byte[] getPeerTransportParams() {
        return this.peerQuicTransportParams == null ? null : this.peerQuicTransportParams.clone();
    }

    /**
     * Returns the ALPN protocol negotiated during the TLS handshake; available after
     * processClientHello completes.
     */
    public String getNegotiatedAlpn() {
        return negotiatedAlpn;
    }

    /**
     * Sets the SCID and original DCID that need to be written into QUIC transport parameters
     * according to RFC 9000 §7.3.
     */
    public void setConnectionIds(byte[] sourceConnectionId, byte[] originalDestinationCid) {
        this.sourceConnectionId = sourceConnectionId;
        this.originalDestinationCid = originalDestinationCid;
    }

    public void setRetrySourceConnectionId(byte[] cid) {
        this.retrySourceConnectionId = cid == null ? null : cid.clone();
    }

    // ── Key Schedule (RFC 8446 §7.1) ───────────────────────────────────

    /**
     * Returns the SNI server_name from ClientHello; available after processClientHello completes,
     * or null if it was not present.
     */
    public String getPeerSniHost() {
        return peerSniHost;
    }

    /** Returns the reference identity used by the client to verify the server. */
    public String getPeerHost() {
        return this.peerHost;
    }

    private boolean parseClientHello(byte[] msg, BitSet offeredSignatures, BitSet certificateSignatures) throws QuicTlsAlertException, QuicException {
        if (msg.length < 4) {
            return false;
        }

        int type = msg[0] & 0xFF;
        if (type != HT_CLIENT_HELLO) {
            StringBuilder dbg = new StringBuilder("parseClientHello: bad type=0x" + Integer.toHexString(type) + " len=" + msg.length + " bytes:");
            for (int ii = 0; ii < Math.min(msg.length, 32); ii++) {
                dbg.append(String.format(" %02x", msg[ii] & 0xFF));
            }
            logger.error(dbg.toString());
            return false;
        }

        int length = ((msg[1] & 0xFF) << 16) | ((msg[2] & 0xFF) << 8) | (msg[3] & 0xFF);
        int pos = 4;
        int end = 4 + length;
        if (end > msg.length) {
            return false;
        }

        if (end - pos < 2 + 32 + 1 + 2) {
            throw new QuicTlsAlertException(50, "Truncated ClientHello");
        }
        checkHelloLegacyVersion(msg, pos);
        pos += 2;

        // random, fixed at 32 bytes.
        this.clientRandom = new byte[32];
        System.arraycopy(msg, pos, clientRandom, 0, 32);
        pos += 32;

        if (msg[pos++] != 0) {
            throw new QuicException(QuicErrorCode.PROTOCOL_VIOLATION, "QUIC forbids TLS middlebox compatibility mode");
        }

        // cipher_suites
        int csLen = ((msg[pos] & 0xFF) << 8) | (msg[pos + 1] & 0xFF);
        pos += 2;
        if (csLen < 2 || (csLen & 1) != 0 || csLen >= end - pos) {
            throw new QuicTlsAlertException(50, "Invalid ClientHello cipher suite list length");
        }
        Set<QuicCipher> offeredCiphers = EnumSet.noneOf(QuicCipher.class);
        for (int i = 0; i < csLen; i += 2) {
            int suite = ((msg[pos + i] & 0xFF) << 8) | (msg[pos + i + 1] & 0xFF);
            QuicCipher cipher = QuicCipher.fromSuite(suite);
            if (cipher != null) {
                offeredCiphers.add(cipher);
            }
        }

        QuicCipher selectedCipher = this.enabledCiphers.stream().filter(offeredCiphers::contains).findFirst().orElse(null);
        pos += csLen;
        int compLen = msg[pos++] & 255;
        if (compLen > end - pos) {
            throw new QuicTlsAlertException(50, "Truncated ClientHello compression methods");
        }

        boolean nullCompression = compLen == 1 && msg[pos] == 0;
        pos = checkHelloVersion(msg, pos + compLen, end, true);
        if (selectedCipher == null) {
            throw new QuicTlsAlertException(40, "No mutually supported cipher suite");
        }
        if (this.helloRetried && selectedCipher != this.negotiatedCipher) {
            throw new QuicTlsAlertException(47, "ClientHello changed the selected cipher after HelloRetryRequest");
        }
        this.negotiatedCipher = selectedCipher;

        if (!nullCompression) {
            throw new QuicTlsAlertException(47, "TLS 1.3 requires exactly one null compression method");
        }

        BitSet extensionTypes = new BitSet();
        ByteBuffer groupsOffered = null;
        int sharesStart = 0;
        int sharesEnd = 0;

        while (pos < end) {
            int extType = ((msg[pos] & 255) << 8) | (msg[pos + 1] & 255);
            int extLen = ((msg[pos + 2] & 255) << 8) | (msg[pos + 3] & 255);
            pos += 4;
            int extDataEnd = pos + extLen;
            if (extensionTypes.get(extType)) {
                throw new QuicTlsAlertException(47, "Duplicate ClientHello extension: " + extType);
            }
            extensionTypes.set(extType);
            if (!QuicTlsExtensionContext.CLIENT_HELLO.permits(extType)) {
                throw new QuicTlsAlertException(47, "TLS extension is not permitted in ClientHello: " + extType);
            }
            switch (extType) {
                case ClientCertificateRequest.CERTIFICATE_AUTHORITIES:
                    this.identity.setServerSelectionAuthorities(ClientCertificateRequest.readAuthorities(ByteBuffer.wrap(msg, pos, extLen)));
                    break;
                case QuicTlsExtensionContext.EXT_POST_HANDSHAKE_AUTH:
                    if (extLen != 0) {
                        throw new QuicTlsAlertException(50, "ClientHello post_handshake_auth must be empty");
                    }
                    break;
                case EXT_SUPPORTED_GROUPS:
                    validateSupportedGroups(msg, pos, extLen);
                    groupsOffered = ByteBuffer.wrap(msg, pos + 2, extLen - 2);
                    break;
                case EXT_PRE_SHARED_KEY:
                    if (extDataEnd != end) {
                        throw new QuicTlsAlertException(47, "pre_shared_key must be the last ClientHello extension");
                    }
                    validateOfferedPsks(ByteBuffer.wrap(msg, pos, extLen));
                    break;
                case EXT_PSK_MODES:
                    if (extLen < 2 || Byte.toUnsignedInt(msg[pos]) != extLen - 1) {
                        throw new QuicTlsAlertException(50, "Invalid PSK key exchange modes vector");
                    }
                    break;
                case EXT_EARLY_DATA:
                    if (this.helloRetried) {
                        throw new QuicTlsAlertException(47, "Retried ClientHello contains early_data");
                    }
                    if (extLen != 0) {
                        throw new QuicTlsAlertException(50, "ClientHello early_data must be empty");
                    }
                    break;
                case EXT_SIGNATURE_ALGORITHMS_CERT:
                case EXT_SIGNATURE_ALGORITHMS:
                    if (extLen < 4 || (extLen & 1) != 0 || (((msg[pos] & 0xFF) << 8) | (msg[pos + 1] & 0xFF)) != extLen - 2) {
                        throw new QuicTlsAlertException(50, "Invalid signature_algorithms vector");
                    }
                    BitSet schemes = extType == EXT_SIGNATURE_ALGORITHMS ? offeredSignatures : certificateSignatures;
                    for (int i = pos + 2; i < extDataEnd; i += 2) {
                        schemes.set(((msg[i] & 0xFF) << 8) | (msg[i + 1] & 0xFF));
                    }
                    break;
                case EXT_KEY_SHARE:
                    if (this.helloRetried && (extLen < 6 || ((msg[pos + 2] & 255) << 8 | (msg[pos + 3] & 255)) != this.requestedGroup || ((msg[pos + 4] & 255) << 8 | (msg[pos + 5] & 255)) != extLen - 6)) {
                        throw new QuicTlsAlertException(47, "Retried ClientHello must supply exactly the requested key share");
                    }
                    sharesStart = pos;
                    sharesEnd = extDataEnd;
                    break;
                case EXT_QUIC_TRANSPORT_PARAMS:
                    peerQuicTransportParams = new byte[extLen];
                    System.arraycopy(msg, pos, peerQuicTransportParams, 0, extLen);
                    break;
                case EXT_ALPN:
                    this.peerAlpnProtocols = parseAlpnProtocols(msg, pos, extDataEnd);
                    break;
                case EXT_SERVER_NAME:
                    this.peerSniHost = readClientServerName(msg, pos, extDataEnd);
                    String configuredName = this.sslCertConfig.getSniHostName();
                    if (this.peerSniHost != null && StringUtils.isNotEmpty(configuredName) && !this.peerSniHost.equalsIgnoreCase(dnsName(configuredName))) {
                        throw new QuicTlsAlertException(112, "Unrecognized server name");
                    }
                    break;
                default:
                    break;
            }
            pos = extDataEnd;
        }

        if (!extensionTypes.get(EXT_QUIC_TRANSPORT_PARAMS)) {
            throw new QuicTlsAlertException(109, "ClientHello is missing QUIC transport parameters");
        }
        boolean offeredPsk = extensionTypes.get(EXT_PRE_SHARED_KEY);
        if (offeredPsk && !extensionTypes.get(EXT_PSK_MODES)) {
            throw new QuicTlsAlertException(109, "PSK offer requires psk_key_exchange_modes");
        }
        if (extensionTypes.get(EXT_EARLY_DATA) && !offeredPsk) {
            throw new QuicTlsAlertException(109, "Early data requires a PSK offer");
        }
        boolean groups = extensionTypes.get(EXT_SUPPORTED_GROUPS);
        boolean shares = extensionTypes.get(EXT_KEY_SHARE);
        if (groups != shares || (!offeredPsk && !groups)) {
            throw new QuicTlsAlertException(109, "ClientHello must offer supported_groups and key_share together");
        }
        if (offeredPsk && !groups) {
            throw new QuicTlsAlertException(40, "No acceptable PSK or certificate-based key exchange");
        }
        if (!this.keyExchange.readClientShares(msg, sharesStart, sharesEnd, groupsOffered.duplicate())) {
            if (this.helloRetried) {
                throw new QuicTlsAlertException(47, "Missing requested ClientHello key share");
            }
            this.requestedGroup = 0;
            while (groupsOffered.hasRemaining()) {
                int group = Short.toUnsignedInt(groupsOffered.getShort());
                if (group == GROUP_X25519) {
                    this.requestedGroup = group;
                    break;
                }
                if (group == GROUP_SECP256R1) {
                    this.requestedGroup = group;
                }
            }
            if (this.requestedGroup == 0) {
                throw new QuicTlsAlertException(40, "No mutually supported key exchange group");
            }
        }
        return true;
    }

    private void selectServerPsk(byte[] hello, BitSet offeredSignatures, BitSet certificateSignatures) throws Exception {
        if (this.serverResumptionCache == null) {
            return;
        }
        ByteBuffer extensions = ByteBuffer.wrap(hello);
        positionAtClientExtensions(extensions);
        extensions.getShort();
        this.peerOffersPskDhe = false;
        boolean offeredEarlyData = false;
        int identitiesOffset = -1;
        while (extensions.hasRemaining()) {
            int type = Short.toUnsignedInt(extensions.getShort());
            int length = Short.toUnsignedInt(extensions.getShort());
            int end = extensions.position() + length;
            if (type == EXT_PSK_MODES) {
                extensions.get();
                while (extensions.position() < end) {
                    this.peerOffersPskDhe |= Byte.toUnsignedInt(extensions.get()) == 1;
                }
            } else if (type == EXT_EARLY_DATA) {
                offeredEarlyData = true;
            } else if (type == EXT_PRE_SHARED_KEY) {
                identitiesOffset = extensions.position();
            }
            extensions.position(end);
        }
        if (!this.peerOffersPskDhe || identitiesOffset < 0) {
            clearServerResumption();
            return;
        }

        ByteBuffer fields = ByteBuffer.wrap(hello);
        fields.position(identitiesOffset);
        int identitiesLength = Short.toUnsignedInt(fields.getShort());
        int identitiesEnd = fields.position() + identitiesLength;
        int binderOffset = identitiesEnd;
        fields.position(identitiesEnd);
        int bindersLength = Short.toUnsignedInt(fields.getShort());
        ByteBuffer binders = fields.slice(fields.position(), bindersLength);
        fields.position(identitiesOffset + 2);
        MessageDigest partial = (MessageDigest) this.transcriptHash.clone();
        partial.update(hello, 0, binderOffset);
        byte[] transcript = partial.digest();
        int index = 0;
        if (this.helloRetried && this.resumptionSession != null && !this.serverResumptionCache.canResumeClaimed(this.resumptionSession)) {
            clearServerResumption();
        }
        while (fields.position() < identitiesEnd) {
            int length = Short.toUnsignedInt(fields.getShort());
            byte[] identity = new byte[length];
            fields.get(identity);
            long obfuscatedAge = Integer.toUnsignedLong(fields.getInt());
            int binderLength = Byte.toUnsignedInt(binders.get());
            byte[] binder = new byte[binderLength];
            binders.get(binder);
            QuicResumptionCache.Session candidate = this.helloRetried && this.resumptionSession != null && MessageDigest.isEqual(identity, this.resumptionSession.ticket()) ? this.resumptionSession : this.serverResumptionCache.find(this.firstFlightVersion, identity);
            if (candidate != null) {
                boolean owned = candidate != this.resumptionSession;
                try {
                    if (serverSessionMatchesScope(candidate)) {
                        byte[] secret = candidate.psk();
                        try {
                            if (!MessageDigest.isEqual(QuicResumptionSecrets.binder(secret, transcript), binder)) {
                                throw new QuicTlsAlertException(51, "Invalid PSK binder");
                            }
                            QuicResumptionCache.Session claimed = null;
                            if (candidate.credentialsUnchanged() && this.identity.serverSessionMatches(candidate.localChain(), this.peerSniHost, offeredSignatures, certificateSignatures) && this.identity.previousClientMatches(candidate.peerChain())) {
                                if (owned) {
                                    claimed = this.serverResumptionCache.takeIfUnchanged(candidate);
                                } else if (this.serverResumptionCache.canResumeClaimed(candidate)) {
                                    claimed = candidate;
                                }
                            }
                            if (claimed != null) {
                                if (owned) {
                                    clearServerResumption();
                                } else if (this.resumptionPsk != null) {
                                    Arrays.fill(this.resumptionPsk, (byte) 0);
                                }
                                this.resumptionSession = claimed;
                                this.resumptionPsk = secret.clone();
                                this.sessionResumed = true;
                                this.selectedPskIdentity = index;
                                if (offeredEarlyData && claimed.cipher == this.negotiatedCipher && index == 0 && !this.helloRetried && this.keyExchange.hasPeerShare() && this.firstFlightVersion == this.quicVersion.getVersion() && this.serverResumptionCache.freshForEarlyData(claimed, obfuscatedAge) && QuicTransportParameterReader.permitsRememberedLimits(claimed.earlyDataParameters, QuicTransportParameterReader.rememberForEarlyData(encodeTransportParams())) && acceptsEarlyData(claimed)) {
                                    byte[] traffic = QuicResumptionSecrets.clientEarlyTraffic(secret, QuicCrypto.sha256(hello));
                                    try {
                                        this.earlyReadKeys = QuicCrypto.derivePacketKeys(traffic, this.quicVersion, this.negotiatedCipher);
                                    } finally {
                                        eraseSecret(traffic);
                                    }
                                }
                                this.identity.setPeerCertChain(claimed.peerChain());
                                this.identity.setLocalCertChain(claimed.localChain());
                                return;
                            }
                        } finally {
                            Arrays.fill(secret, (byte) 0);
                        }
                    }
                } finally {
                    if (owned) {
                        candidate.close();
                    }
                }
            }
            index++;
        }
        clearServerResumption();
    }

    private boolean serverSessionMatchesScope(QuicResumptionCache.Session candidate) throws QuicTlsAlertException {
        if (candidate.sslConfig != this.sslCertConfig || candidate.peerPort != this.resumptionLocalPort || !Objects.equals(candidate.peerHost, this.peerSniHost) || this.peerAlpnProtocols == null || !this.peerAlpnProtocols.contains(candidate.alpn)) {
            return false;
        }
        return selectServerAlpn().equals(candidate.alpn);
    }

    private void clearServerResumption() {
        discardOfferedResumption();
        this.sessionResumed = false;
    }

    private byte[] buildServerHello() throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream(256);

        // legacy_version
        writeUint16(out, TLS_VERSION_12);

        // random
        out.write(serverRandom);

        // legacy_session_id_echo
        out.write(0);

        // cipher_suite
        writeUint16(out, this.negotiatedCipher.suite);

        // legacy_compression_method
        out.write(0x00);

        // extensions
        byte[] exts = buildServerHelloExtensions();
        writeUint16(out, exts.length);
        out.write(exts);

        return wrapHandshakeMessage(HT_SERVER_HELLO, out.toByteArray());
    }

    private byte[] buildServerHelloExtensions() throws Exception {
        ByteArrayOutputStream exts = new ByteArrayOutputStream(128);

        // supported_versions extension
        byte[] svExt = new byte[] { (byte) (EXT_SUPPORTED_VERSIONS >> 8), (byte) (EXT_SUPPORTED_VERSIONS & 0xFF), 0x00, 0x02, // length = 2
                (byte) (TLS_VERSION_13 >> 8), (byte) (TLS_VERSION_13 & 0xFF) };
        exts.write(svExt);

        if (this.serverRandom == HELLO_RETRY_RANDOM) {
            exts.writeBytes(ByteBuffer.allocate(6).putShort((short) EXT_KEY_SHARE).putShort((short) 2).putShort((short) this.keyExchange.group()).array());
            return exts.toByteArray();
        }

        // key_share extension (server's public key, group matches negotiated algorithm)
        byte[] serverPubKeyBytes = this.keyExchange.publicKey();
        writeUint16(exts, EXT_KEY_SHARE);
        writeUint16(exts, 4 + serverPubKeyBytes.length);
        writeUint16(exts, this.keyExchange.group());
        writeUint16(exts, serverPubKeyBytes.length);
        exts.writeBytes(serverPubKeyBytes);
        if (this.sessionResumed) {
            exts.writeBytes(ByteBuffer.allocate(6).putShort((short) EXT_PRE_SHARED_KEY).putShort((short) 2).putShort((short) this.selectedPskIdentity).array());
        }

        return exts.toByteArray();
    }

    private String selectServerAlpn() throws QuicTlsAlertException {
        if (this.negotiatedAlpn != null) {
            return this.negotiatedAlpn;
        }
        if (CollectionUtils.isEmpty(this.peerAlpnProtocols)) {
            throw new QuicTlsAlertException(120, "QUIC requires ALPN negotiation");
        }
        String selected = this.sslCertConfig.negotiateAlpn(this.channel, List.copyOf(this.peerAlpnProtocols));
        if (selected == null || !this.peerAlpnProtocols.contains(selected)) {
            throw new QuicTlsAlertException(120, "No mutually supported application protocol");
        }
        this.negotiatedAlpn = selected;
        return selected;
    }

    private byte[] buildEncryptedExtensions() throws Exception {
        String selected = selectServerAlpn();
        boolean matchedConfiguredName = this.peerSniHost != null && StringUtils.isNotEmpty(this.sslCertConfig.getSniHostName());
        boolean matchedCertificateName = !this.sessionResumed && this.identity.matchesServerCertificateName(this.peerSniHost);
        boolean acknowledgeSni = matchedConfiguredName || matchedCertificateName;
        return QuicTlsEncryptedExtensions.encode(selected, acknowledgeSni, this.earlyReadKeys != null, encodeTransportParams());
    }

    // Client-side TLS 1.3 handshake.

    public X509Certificate[] getLocalCertChain() {
        return this.identity.getLocalCertChain();
    }

    private byte[] buildFinished(boolean client, byte[] transcriptHash) throws Exception {
        return wrapHandshakeMessage(HT_FINISHED, this.keySchedule.finishedVerifyData(client, transcriptHash));
    }

    void deriveHandshakeSecrets(byte[] shared, byte[] scalar, MessageDigest transcript) throws Exception {
        this.sharedSecret = shared;
        this.keyExchange.ownX25519Scalar(scalar);
        this.transcriptHash = transcript;
        deriveHandshakeSecrets();
    }

    private void deriveHandshakeSecrets() throws Exception {
        byte[] earlySecret = null;
        try {
            earlySecret = QuicTlsKeySchedule.deriveEarlySecret(this.sessionResumed, this.resumptionPsk);
            eraseConsumedResumptionPsk();
            this.keySchedule.deriveHandshakeSecrets(earlySecret, this.sharedSecret, this.transcriptHash, this.quicVersion, this.negotiatedCipher);
        } finally {
            eraseSecret(earlySecret);
            discardEphemeralSecrets();
            eraseConsumedResumptionPsk();
        }
    }

    boolean matchesMasterSecret(byte[] expected) {
        return this.keySchedule.matchesMasterSecret(expected);
    }

    boolean hasHandshakeSecrets() {
        return this.keySchedule.hasHandshakeSecrets();
    }

    java.util.function.BooleanSupplier masterRetentionStatus() {
        return this.keySchedule.masterRetentionStatus();
    }

    java.util.function.BooleanSupplier masterErasureStatus() {
        return this.keySchedule.masterErasureStatus();
    }

    void deriveResumptionMaster() throws Exception {
        this.keySchedule.deriveResumptionMaster(this.transcriptHash);
    }

    void deriveApplicationSecrets() throws Exception {
        this.keySchedule.deriveApplicationSecrets(this.transcriptHash);
    }

    byte[] deriveTicketPsk(byte[] ticketNonce) throws Exception {
        return this.keySchedule.deriveTicketPsk(ticketNonce);
    }

    private void eraseConsumedResumptionPsk() {
        if (this.sessionResumed) {
            eraseSecret(this.resumptionPsk);
            this.resumptionPsk = null;
            if (this.resumptionSession != null) {
                this.resumptionSession.close();
            }
        }
    }

    public byte[] issueNewSessionTicket(QuicTicketDecision decision) throws Exception {
        if (this.clientMode || !this.keySchedule.hasResumptionSecret() || this.serverResumptionCache == null) {
            return null;
        }
        if (!this.peerOffersPskDhe) {
            destroyResumptionSecret();
            return null;
        }
        SecureRandom random = new SecureRandom();
        byte[] nonce = new byte[8];
        byte[] ticket = new byte[32];
        random.nextBytes(nonce);
        random.nextBytes(ticket);
        long ageAdd = Integer.toUnsignedLong(random.nextInt());
        boolean permitsEarlyData = decision.isAllowed();
        byte[] psk = null;
        try {
            psk = deriveTicketPsk(nonce);
            var earlyDataParameters = permitsEarlyData ? QuicTransportParameterReader.rememberForEarlyData(encodeTransportParams()) : null;
            if (!this.serverResumptionCache.put(this.quicVersion.getVersion(), ticket, psk, 86400, ageAdd, this.sslCertConfig, this.peerSniHost, this.resumptionLocalPort, this.negotiatedAlpn, this.identity.peerCertChain(), this.identity.localCertChain(), null, null, earlyDataParameters, decision.snapshot(), this.negotiatedCipher)) {
                return null;
            }
        } finally {
            eraseSecret(psk);
            destroyResumptionSecret();
        }
        ByteBuffer body = ByteBuffer.allocate(4 + 4 + 1 + nonce.length + 2 + ticket.length + 2 + (permitsEarlyData ? 8 : 0));
        body.putInt(86400).putInt((int) ageAdd).put((byte) nonce.length).put(nonce).putShort((short) ticket.length).put(ticket).putShort((short) (permitsEarlyData ? 8 : 0));
        if (permitsEarlyData) {
            body.putShort((short) EXT_EARLY_DATA).putShort((short) 4).putInt(-1);
        }
        return wrapHandshakeMessage(4, body.array());
    }

    public void acceptNewSessionTicket(byte[] body, int peerPort) throws Exception {
        boolean permitsEarlyData = QuicTlsSessionTicket.validateNewSessionTicket(body);
        if (!this.clientMode || !this.keySchedule.hasResumptionSecret()) {
            return;
        }
        ByteBuffer fields = ByteBuffer.wrap(body);
        long lifetime = Integer.toUnsignedLong(fields.getInt());
        if (lifetime > QuicResumptionCache.MAX_LIFETIME_SECONDS) {
            return;
        }
        long ageAdd = Integer.toUnsignedLong(fields.getInt());
        byte[] nonce = new byte[Byte.toUnsignedInt(fields.get())];
        fields.get(nonce);
        byte[] ticket = new byte[Short.toUnsignedInt(fields.getShort())];
        fields.get(ticket);
        if (lifetime == 0) {
            QuicResumptionCache.CLIENT.discardClientTicket(this.quicVersion.getVersion(), ticket, this.sslCertConfig, this.peerHost, this.clientSniHost, peerPort, this.negotiatedAlpn);
            return;
        }
        byte[] psk = deriveTicketPsk(nonce);
        try {
            QuicResumptionCache.CLIENT.put(this.quicVersion.getVersion(), ticket, psk, lifetime, ageAdd, this.sslCertConfig, this.peerHost, this.clientSniHost, peerPort, this.negotiatedAlpn, this.identity.peerCertChain(), this.identity.localCertChain(), this.identity.clientSelectionTypes(), this.identity.clientSelectionAuthorities(), permitsEarlyData && this.peerQuicTransportParams != null ? QuicTransportParameterReader.rememberForEarlyData(this.peerQuicTransportParams) : null, Optional.empty(), this.negotiatedCipher);
        } finally {
            Arrays.fill(psk, (byte) 0);
        }
    }

    public void destroyResumptionSecret() {
        discardOfferedResumption();
        this.keySchedule.destroyResumptionSecret();
    }

    /**
     * Generates and returns a TLS ClientHello for QUIC client mode, including X25519 key share,
     * ALPN, SNI, and transport parameters.
     */
    public byte[] generateClientHello() throws Exception {
        this.transcriptHash = MessageDigest.getInstance("SHA-256");

        selectClientResumption();
        try {
            this.keyExchange.generateX25519(generateX25519Scalar());
            this.clientRandom = new byte[32];
            new SecureRandom().nextBytes(clientRandom);

            byte[] clientHello;
            try {
                clientHello = buildClientHelloMessage();
            } catch (IllegalArgumentException tooLarge) {
                if (this.resumptionSession == null) {
                    throw tooLarge;
                }
                discardOfferedResumption();
                clientHello = buildClientHelloMessage();
            }
            if (this.resumptionSession != null) {
                writeClientBinder(clientHello, this.transcriptHash);
            }
            this.helloRetry.rememberClientHello(clientHello);
            transcriptHash.update(clientHello);
            return clientHello;
        } catch (Exception | Error failure) {
            discardEphemeralSecrets();
            discardOfferedResumption();
            throw failure;
        }
    }

    public void setResumptionPeerPort(int port) {
        this.resumptionPeerPort = port;
    }

    public void setResumptionLocalPort(int port) {
        this.resumptionLocalPort = port;
    }

    public void setServerResumptionCache(QuicResumptionCache cache) {
        this.serverResumptionCache = cache;
    }

    private void selectClientResumption() throws Exception {
        if (this.resumptionPeerPort == 0) {
            return;
        }
        QuicResumptionCache cache = QuicResumptionCache.CLIENT;
        String[] offeredAlpn = this.sslCertConfig.getAppProtocol();
        // Bound the number of candidates even while other handshakes are adding new tickets.
        for (int remaining = cache.size(); remaining > 0; remaining--) {
            QuicResumptionCache.Session candidate = cache.takeClient(this.firstFlightVersion, this.sslCertConfig, this.peerHost, this.clientSniHost, this.resumptionPeerPort, offeredAlpn);
            if (candidate == null || tryClientResumption(candidate)) {
                return;
            }
        }
    }

    private boolean tryClientResumption(QuicResumptionCache.Session candidate) throws Exception {
        boolean accepted = false;
        try {
            this.identity.setPeerCertChain(candidate.peerChain());
            if (!candidate.credentialsUnchanged() || this.identity.peerCertChain().length == 0 || !this.identity.hasOriginalClientIdentity(candidate.localChain(), candidate.clientKeyTypes(), candidate.clientAuthorities())) {
                return false;
            }
            this.identity.authenticateServer();
            if (candidate.expired(System.nanoTime())) {
                return false;
            }
            this.resumptionPsk = candidate.psk();
            this.identity.setLocalCertChain(candidate.localChain());
            this.identity.setClientSelectionTypes(candidate.clientKeyTypes());
            this.identity.setClientSelectionAuthorities(candidate.clientAuthorities());
            this.resumptionSession = candidate;
            accepted = true;
            return true;
        } catch (GeneralSecurityException failure) {
            // A changed trust policy makes this ticket ineligible for resumption.
            return false;
        } finally {
            if (!accepted) {
                candidate.close();
                this.identity.setPeerCertChain(null);
                if (this.resumptionPsk != null) {
                    Arrays.fill(this.resumptionPsk, (byte) 0);
                    this.resumptionPsk = null;
                }
            }
        }
    }

    private void writeClientBinder(byte[] hello, MessageDigest prefix) throws Exception {
        // A single SHA-256 binder is last, preceded by its vector and element lengths.
        int binderOffset = hello.length - 35;
        MessageDigest transcript = (MessageDigest) prefix.clone();
        transcript.update(hello, 0, binderOffset);
        byte[] binder = QuicResumptionSecrets.binder(this.resumptionPsk, transcript.digest());
        System.arraycopy(binder, 0, hello, hello.length - binder.length, binder.length);
        Arrays.fill(binder, (byte) 0);
    }

    boolean hasResumptionOffer() {
        return this.resumptionPsk != null || this.resumptionSession != null;
    }

    boolean matchesResumptionOffer(byte[] expected) {
        return MessageDigest.isEqual(this.resumptionPsk, expected) && this.resumptionSession != null && this.resumptionSession.matchesPsk(expected);
    }

    java.util.function.BooleanSupplier resumptionErasureStatus() {
        byte[] offered = this.resumptionPsk;
        var session = this.resumptionSession;
        if (offered == null || session == null) {
            throw new IllegalStateException("No active QUIC resumption offer");
        }
        byte[] erased = new byte[offered.length];
        return () -> Arrays.equals(offered, erased) && session.isPskErased();
    }

    private void discardOfferedResumption() {
        if (this.resumptionPsk != null) {
            Arrays.fill(this.resumptionPsk, (byte) 0);
            this.resumptionPsk = null;
        }
        if (this.resumptionSession != null) {
            this.resumptionSession.close();
            this.resumptionSession = null;
        }
    }

    /**
     * Processes a TLS ServerHello from a QUIC Initial packet, extracting key_share and deriving
     * Handshake-level keys.
     */
    public boolean processServerHello(byte[] serverHello) throws Exception {
        try {
            return processServerHelloMessage(serverHello);
        } catch (Exception | Error failure) {
            discardEphemeralSecrets();
            discardOfferedResumption();
            throw failure;
        }
    }

    private boolean processServerHelloMessage(byte[] serverHello) throws Exception {
        if (serverHello == null || serverHello.length < 4) {
            return false;
        }

        int type = serverHello[0] & 0xFF;
        if (type != HT_SERVER_HELLO) {
            return false;
        }

        int length = ((serverHello[1] & 0xFF) << 16) | ((serverHello[2] & 0xFF) << 8) | (serverHello[3] & 0xFF);
        int pos = 4;
        int end = 4 + length;
        if (end > serverHello.length) {
            return false;
        }

        if (end - pos < 2 + 32 + 1 + 2 + 1) {
            throw new QuicTlsAlertException(50, "Truncated ServerHello");
        }
        // With supported_versions the version is negotiated independently of this field.
        int legacyVersion = checkHelloLegacyVersion(serverHello, pos);
        pos += 2;

        // server_random, 32 bytes long.
        this.serverRandom = new byte[32];
        System.arraycopy(serverHello, pos, serverRandom, 0, 32);
        pos += 32;

        int sessionLength = serverHello[pos++] & 255;
        if (end - pos < sessionLength + 3) {
            throw new QuicTlsAlertException(50, "Truncated ServerHello session or cipher fields");
        }
        pos += sessionLength;
        int cipherSuite = (serverHello[pos] & 255) << 8 | (serverHello[pos + 1] & 255);
        pos += 2;
        int compression = serverHello[pos++] & 255;
        pos = checkHelloVersion(serverHello, pos, end, false);
        boolean retry = Arrays.equals(this.serverRandom, HELLO_RETRY_RANDOM);
        if (retry && this.helloRetried) {
            throw new QuicTlsAlertException(10, "Second HelloRetryRequest");
        }
        if (retry && legacyVersion != TLS_VERSION_12) {
            throw new QuicTlsAlertException(47, "Invalid HelloRetryRequest legacy version");
        }

        if (sessionLength != 0) {
            throw new QuicTlsAlertException(47, "ServerHello did not echo the empty legacy session ID");
        }
        QuicCipher selectedCipher = QuicCipher.fromSuite(cipherSuite);
        if (selectedCipher == null || !this.enabledCiphers.contains(selectedCipher)) {
            throw new QuicTlsAlertException(47, "Server selected an unoffered cipher suite");
        }
        if (this.helloRetried && selectedCipher != this.negotiatedCipher) {
            throw new QuicTlsAlertException(47, "Server changed the cipher after HelloRetryRequest");
        }
        this.negotiatedCipher = selectedCipher;
        if (compression != 0) {
            throw new QuicTlsAlertException(47, "TLS 1.3 requires null compression in ServerHello");
        }

        boolean foundKeyShare = false;
        byte[] cookie = null;
        while (pos < end) {
            int extType = ((serverHello[pos] & 255) << 8) | (serverHello[pos + 1] & 255);
            int extLen = ((serverHello[pos + 2] & 255) << 8) | (serverHello[pos + 3] & 255);
            pos += 4;
            switch (extType) {
                case EXT_SUPPORTED_VERSIONS:
                    break;
                case EXT_KEY_SHARE:
                    if (foundKeyShare) {
                        throw new QuicTlsAlertException(47, "Duplicate ServerHello key_share");
                    }
                    if (retry) {
                        if (extLen != 2) {
                            throw new QuicTlsAlertException(50, "Invalid HelloRetryRequest key_share length");
                        }
                        int group = (serverHello[pos] & 255) << 8 | (serverHello[pos + 1] & 255);
                        // The first ClientHello offers X25519 and lists P-256 as its remaining supported group.
                        if (group != GROUP_SECP256R1) {
                            throw new QuicTlsAlertException(47, "HelloRetryRequest selected an unavailable or already offered share");
                        }
                    } else {
                        this.keyExchange.readServerShare(serverHello, pos, extLen);
                    }
                    foundKeyShare = true;
                    break;
                case EXT_PRE_SHARED_KEY:
                    if (retry || this.sessionResumed) {
                        throw new QuicTlsAlertException(47, "Unexpected or repeated pre_shared_key in server hello");
                    }
                    if (this.resumptionSession == null) {
                        throw new QuicTlsAlertException(110, "Unoffered pre_shared_key in server hello");
                    }
                    if (extLen != 2) {
                        throw new QuicTlsAlertException(50, "Invalid selected PSK identity length");
                    }
                    if (serverHello[pos] != 0 || serverHello[pos + 1] != 0) {
                        throw new QuicTlsAlertException(47, "Server selected an unoffered PSK identity");
                    }
                    this.sessionResumed = true;
                    break;
                case EXT_COOKIE:
                    if (!retry || cookie != null) {
                        throw new QuicTlsAlertException(47, "Unexpected or repeated cookie extension");
                    }
                    if (extLen < 3 || ((serverHello[pos] & 255) << 8 | (serverHello[pos + 1] & 255)) != extLen - 2) {
                        throw new QuicTlsAlertException(50, "Invalid HelloRetryRequest cookie vector");
                    }
                    cookie = Arrays.copyOfRange(serverHello, pos, pos + extLen);
                    break;
                default:
                    QuicTlsExtensionContext context = retry ? QuicTlsExtensionContext.HELLO_RETRY_REQUEST : QuicTlsExtensionContext.SERVER_HELLO;
                    if (!context.permits(extType)) {
                        throw new QuicTlsAlertException(47, "TLS extension is not permitted in " + context + ": " + extType);
                    }
                    throw new QuicTlsAlertException(110, "ServerHello contains an unsolicited TLS extension: " + extType);
            }
            pos += extLen;
        }
        if (retry) {
            if (!foundKeyShare && cookie == null) {
                throw new QuicTlsAlertException(47, "HelloRetryRequest would not change ClientHello");
            }
            this.retryClientHello = this.helloRetry.buildClientHello(foundKeyShare, cookie, this.resumptionSession, this.keyExchange, this::discardOfferedResumption);
            this.helloRetried = true;
            this.helloRetry.clearClientHello();
            addHelloRetryToTranscript(serverHello);
            if (this.resumptionSession != null) {
                writeClientBinder(this.retryClientHello, this.transcriptHash);
            }
            this.transcriptHash.update(this.retryClientHello);
            return true;
        }
        this.helloRetry.clearClientHello();
        if (!foundKeyShare) {
            // A selected PSK must use the psk_dhe_ke mode offered by this client.
            int alert = this.sessionResumed ? 47 : 109;
            throw new QuicTlsAlertException(alert, "ServerHello is missing key_share");
        }

        if (!this.sessionResumed) {
            discardOfferedResumption();
            this.identity.setPeerCertChain(null);
            this.identity.setLocalCertChain(null);
        }

        // Add ServerHello into the transcript.
        transcriptHash.update(serverHello);

        this.sharedSecret = this.keyExchange.sharedSecret();

        // Derive Handshake-level keys.
        deriveHandshakeSecrets();
        return true;
    }

    public boolean isSessionResumed() {
        return this.sessionResumed;
    }

    public byte[] takeRetryClientHello() {
        byte[] hello = this.retryClientHello;
        this.retryClientHello = null;
        return hello;
    }

    private void addHelloRetryToTranscript(byte[] retry) {
        byte[] originalHash = this.transcriptHash.digest();
        this.transcriptHash.update(wrapHandshakeMessage(254, originalHash));
        this.transcriptHash.update(retry);
    }

    // Client-side message parsing, private implementation.

    /**
     * Processes concatenated server handshake messages, i.e. EE, Cert, CertVerify, and Finished,
     * and derives application traffic secrets after validation succeeds.
     */
    public boolean processServerHandshakeMessages(byte[] handshakeData) throws Exception {
        int pos = 0;

        // ── 1. Parse EncryptedExtensions ──────────────────────────────
        if (pos + 4 > handshakeData.length) {
            return false;
        }

        int eeType = handshakeData[pos] & 0xFF;
        if (eeType != HT_ENCRYPTED_EXTENSIONS) {
            return false;
        }

        int eeLen = ((handshakeData[pos + 1] & 0xFF) << 16) | ((handshakeData[pos + 2] & 0xFF) << 8) | (handshakeData[pos + 3] & 0xFF);
        if (eeLen > handshakeData.length - pos - 4) {
            throw new QuicTlsAlertException(50, "Truncated EncryptedExtensions body");
        }
        byte[] eeMsg = new byte[4 + eeLen];
        System.arraycopy(handshakeData, pos, eeMsg, 0, eeMsg.length);
        pos += eeMsg.length;

        // Parse the extension list inside EncryptedExtensions.
        parseEncryptedExtensions(eeMsg);
        QuicVersionInformation.validate(this.peerQuicTransportParams, this.quicVersion.getVersion(), true, this.originalVersion);
        if (this.acceptedClientEarlyData && !QuicTransportParameterReader.permitsRememberedLimits(this.offeredEarlyLimits, QuicTransportParameterReader.rememberForEarlyData(this.peerQuicTransportParams), false)) {
            throw new QuicException(QuicErrorCode.PROTOCOL_VIOLATION, "Peer reduced remembered limits after accepting early data");
        }
        transcriptHash.update(eeMsg);

        ClientCertificateRequest request = null;
        if (pos < handshakeData.length && handshakeData[pos] == 13) {
            if (this.sessionResumed) {
                throw new QuicTlsAlertException(10, "CertificateRequest in a PSK handshake");
            }
            byte[] encoded = handshakeMessage(handshakeData, pos, 13);
            request = ClientCertificateRequest.parse(encoded);
            this.transcriptHash.update(encoded);
            pos += encoded.length;
        }

        if (!this.sessionResumed) {
            // ── 2. Parse Certificate ──────────────────────────────────────
            if (pos + 4 > handshakeData.length) {
                return false;
            }

            int certType = handshakeData[pos] & 0xFF;
            if (certType != HT_CERTIFICATE) {
                return false;
            }

            int certLen = ((handshakeData[pos + 1] & 0xFF) << 16) | ((handshakeData[pos + 2] & 0xFF) << 8) | (handshakeData[pos + 3] & 0xFF);
            if (certLen > handshakeData.length - pos - 4) {
                throw new QuicTlsAlertException(50, "Truncated Certificate body");
            }
            byte[] certMsg = new byte[4 + certLen];
            System.arraycopy(handshakeData, pos, certMsg, 0, certMsg.length);
            pos += certMsg.length;

            // Parse and store the server certificate chain.
            this.identity.setPeerCertChain(parseCertificateMessage(certMsg, false));
            transcriptHash.update(certMsg);

            // ── 3. Parse and verify CertificateVerify ─────────────────────
            if (pos + 4 > handshakeData.length) {
                return false;
            }

            int cvType = handshakeData[pos] & 0xFF;
            if (cvType != HT_CERTIFICATE_VERIFY) {
                return false;
            }

            int cvLen = ((handshakeData[pos + 1] & 0xFF) << 16) | ((handshakeData[pos + 2] & 0xFF) << 8) | (handshakeData[pos + 3] & 0xFF);
            if (cvLen > handshakeData.length - pos - 4) {
                throw new QuicTlsAlertException(50, "Truncated CertificateVerify body");
            }
            byte[] cvMsg = new byte[4 + cvLen];
            System.arraycopy(handshakeData, pos, cvMsg, 0, cvMsg.length);
            pos += cvMsg.length;

            // Verify CertificateVerify.
            authenticateCertificateVerify(cvMsg);
        }

        // ── 4. Parse and verify server Finished ───────────────────────
        verifyPeerFinished(handshakeData, pos, false);

        this.identity.authenticateServer();

        // Derive application traffic secrets.
        deriveApplicationSecrets();

        ByteArrayOutputStream authentication = null;
        if (request != null) {
            authentication = new ByteArrayOutputStream();
            int scheme = this.identity.selectClientCredential(request);
            byte[] certificate = scheme < 0 ? wrapHandshakeMessage(HT_CERTIFICATE, new byte[4]) : this.identity.buildCertificate();
            authentication.writeBytes(certificate);
            this.transcriptHash.update(certificate);
            if (scheme >= 0) {
                byte[] verify = buildCertificateVerify(((MessageDigest) this.transcriptHash.clone()).digest(), scheme, this.identity.signingKey(), !this.clientMode);
                authentication.writeBytes(verify);
                this.transcriptHash.update(verify);
            }
        }

        // Generate the client Finished message.
        byte[] transcriptForClientFin = ((MessageDigest) transcriptHash.clone()).digest();
        this.clientFinishedMsg = buildFinished(true, transcriptForClientFin);
        transcriptHash.update(clientFinishedMsg);
        deriveResumptionMaster();
        discardOfferedResumption();
        if (authentication != null) {
            authentication.writeBytes(clientFinishedMsg);
            this.clientAuthenticationFlight = authentication.toByteArray();
        }

        return true;
    }

    public byte[] clientHandshakeFlight() {
        return this.clientAuthenticationFlight == null ? this.clientFinishedMsg : this.clientAuthenticationFlight;
    }

    /**
     * Returns the server certificate chain received during the handshake; available after
     * processServerHandshakeMessages completes.
     */
    public X509Certificate[] getPeerCertChain() {
        return this.identity.peerCertChain();
    }

    private byte[] buildClientHelloMessage() throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream(512);

        // legacy_version (0x0303 for TLS 1.2 compat)
        writeUint16(out, TLS_VERSION_12);

        // random
        out.write(clientRandom);

        // legacy_session_id
        out.write(0);

        // cipher_suites
        writeUint16(out, this.enabledCiphers.size() * 2);
        for (QuicCipher cipher : this.enabledCiphers) {
            writeUint16(out, cipher.suite);
        }

        // legacy_compression_methods: null
        out.write(0x01); // length = 1
        out.write(0x00); // null compression

        // extensions
        byte[] exts = buildClientHelloExtensions();
        if (exts.length > 65535) {
            throw new IllegalArgumentException("ClientHello extensions exceed the TLS length limit");
        }

        writeUint16(out, exts.length);
        out.write(exts);

        return wrapHandshakeMessage(HT_CLIENT_HELLO, out.toByteArray());
    }

    // QUIC transport parameter encoding.

    private byte[] buildClientHelloExtensions() throws Exception {
        ByteArrayOutputStream exts = new ByteArrayOutputStream(512);

        // 1. SNI (server_name) extension
        String sniHost = this.clientSniHost;
        if (sniHost != null) {
            byte[] hostBytes = sniHost.getBytes(StandardCharsets.US_ASCII);
            // ServerNameList structure: list_length(2) + type(1) + name_length(2) + name.
            int sniListLen = 1 + 2 + hostBytes.length;
            int sniExtLen = 2 + sniListLen;
            writeUint16(exts, EXT_SERVER_NAME);
            writeUint16(exts, sniExtLen);
            writeUint16(exts, sniListLen);
            exts.write(0x00); // host_name type
            writeUint16(exts, hostBytes.length);
            exts.write(hostBytes);
            this.peerSniHost = sniHost; // Cache the locally sent SNI for later lookup.
        }

        // 2. supported_versions extension, using the client format with a length-prefixed list.
        writeUint16(exts, EXT_SUPPORTED_VERSIONS);
        exts.write(0x00);
        exts.write(0x03); // ext length = 3
        exts.write(0x02); // list length = 2
        writeUint16(exts, TLS_VERSION_13);

        // 3. supported_groups extension, preferring X25519 with P-256 as fallback.
        writeUint16(exts, EXT_SUPPORTED_GROUPS);
        exts.write(0x00);
        exts.write(0x06); // ext length = 6
        exts.write(0x00);
        exts.write(0x04); // list length = 4 (two 2-byte groups)
        writeUint16(exts, GROUP_X25519);
        writeUint16(exts, GROUP_SECP256R1);

        // 4. signature_algorithms extension.
        exts.write(SIGNATURE_ALGORITHMS_EXTENSION);

        // 5. key_share extension carrying the client X25519 public key.
        byte[] clientPubKeyBytes = this.keyExchange.publicKey();
        int entryLength = 4 + clientPubKeyBytes.length;
        writeUint16(exts, EXT_KEY_SHARE);
        writeUint16(exts, 2 + entryLength);
        writeUint16(exts, entryLength);
        writeUint16(exts, GROUP_X25519);
        writeUint16(exts, clientPubKeyBytes.length);
        exts.writeBytes(clientPubKeyBytes);

        // 6. ALPN extension, written only when a protocol list is configured.
        String[] alpnProtocols = (this.sslCertConfig != null) ? this.sslCertConfig.getAppProtocol() : null;
        this.offeredAlpnProtocols = alpnProtocols == null ? List.of() : Arrays.asList(alpnProtocols.clone());
        if (ArrayUtils.isNotEmpty(alpnProtocols)) {
            ByteArrayOutputStream alpnList = new ByteArrayOutputStream();
            for (String proto : this.offeredAlpnProtocols) {
                byte[] protoBytes = encodeAlpnProtocol(proto);
                if (alpnList.size() + 1 + protoBytes.length > 65533) {
                    throw new IllegalArgumentException("ALPN list exceeds the TLS extension limit");
                }

                alpnList.write(protoBytes.length);
                alpnList.write(protoBytes);
            }
            byte[] alpnListBytes = alpnList.toByteArray();

            writeUint16(exts, EXT_ALPN);
            int alpnExtLen = 2 + alpnListBytes.length;
            writeUint16(exts, alpnExtLen);
            writeUint16(exts, alpnListBytes.length);
            exts.write(alpnListBytes);
        }

        // 7. QUIC transport parameters extension.
        byte[] tpBytes = encodeTransportParams();
        writeUint16(exts, EXT_QUIC_TRANSPORT_PARAMS);
        writeUint16(exts, tpBytes.length);
        exts.write(tpBytes);

        // Advertise PSK with an ephemeral key share even during the original handshake.
        exts.writeBytes(new byte[] { 0, 45, 0, 2, 1, 1 });
        long offerTime = System.nanoTime();
        if (this.resumptionSession != null && this.resumptionSession.expired(offerTime)) {
            discardOfferedResumption();
        }
        this.offeredEarlyAlpn = null;
        this.offeredEarlyCipher = null;
        boolean canOfferEarlyData = !this.helloRetried && this.clientEarlyData != null && this.resumptionSession != null && this.enabledCiphers.contains(this.resumptionSession.cipher) && this.firstFlightVersion == this.quicVersion.getVersion();
        if (canOfferEarlyData && this.clientEarlyData.test(this.resumptionSession.earlyDataParameters) && acceptsEarlyData(this.resumptionSession)) {
            this.offeredEarlyAlpn = this.resumptionSession.alpn;
            this.offeredEarlyCipher = this.resumptionSession.cipher;
            this.offeredEarlyLimits = this.resumptionSession.earlyDataParameters;
            exts.writeBytes(new byte[] { 0, EXT_EARLY_DATA, 0, 0 });
        }
        if (this.resumptionSession != null) {
            byte[] ticket = this.resumptionSession.ticket();
            ByteBuffer offer = ByteBuffer.allocate(2 + 2 + ticket.length + 4 + 2 + 1 + 32);
            offer.putShort((short) (2 + ticket.length + 4)).putShort((short) ticket.length).put(ticket).putInt((int) this.resumptionSession.obfuscatedAge(offerTime)).putShort((short) 33).put((byte) 32).put(new byte[32]);
            exts.write(EXT_PRE_SHARED_KEY >>> 8);
            exts.write(EXT_PRE_SHARED_KEY);
            exts.write(offer.capacity() >>> 8);
            exts.write(offer.capacity());
            exts.writeBytes(offer.array());
        }

        return exts.toByteArray();
    }

    private void parseEncryptedExtensions(byte[] message) throws QuicTlsAlertException {
        QuicTlsEncryptedExtensions selected = QuicTlsEncryptedExtensions.decode(message, this.offeredAlpnProtocols, this.offeredEarlyAlpn, this.peerSniHost != null, this.helloRetried, this.sessionResumed && this.negotiatedCipher == this.offeredEarlyCipher && this.firstFlightVersion == this.quicVersion.getVersion());
        this.negotiatedAlpn = selected.getProtocol();
        this.peerQuicTransportParams = selected.getTransportParameters();
        this.acceptedClientEarlyData = selected.isEarlyDataAccepted();
    }

    private void authenticateCertificateVerify(byte[] cvMsg) throws Exception {
        byte[] transcriptBeforeCv = ((MessageDigest) transcriptHash.clone()).digest();
        try {
            if (!verifyCertificateVerify(cvMsg, transcriptBeforeCv, this.identity.peerCertChain()[0], this.clientMode)) {
                throw new QuicTlsAlertException(51, "Invalid CertificateVerify signature");
            }
        } catch (SignatureException invalidSignature) {
            QuicTlsAlertException alert = new QuicTlsAlertException(51, "Invalid CertificateVerify signature");
            alert.initCause(invalidSignature);
            throw alert;
        }

        transcriptHash.update(cvMsg);
    }

    private void verifyPeerFinished(byte[] message, int offset, boolean client) throws Exception {
        if (message == null || message.length - offset < 4) {
            throw new QuicTlsAlertException(50, "Truncated Finished header");
        }
        if ((message[offset] & 0xFF) != HT_FINISHED) {
            throw new QuicTlsAlertException(10, "Expected TLS Finished");
        }
        int length = ((message[offset + 1] & 0xFF) << 16) | ((message[offset + 2] & 0xFF) << 8) | (message[offset + 3] & 0xFF);
        if (length != this.transcriptHash.getDigestLength() || length != message.length - offset - 4) {
            throw new QuicTlsAlertException(50, "Invalid Finished verify_data length");
        }
        byte[] transcript = ((MessageDigest) this.transcriptHash.clone()).digest();
        byte[] expected = this.keySchedule.finishedVerifyData(client, transcript);
        byte[] received = Arrays.copyOfRange(message, offset + 4, message.length);
        if (!MessageDigest.isEqual(expected, received)) {
            throw new QuicTlsAlertException(51, "Finished transcript verification failed");
        }
        this.transcriptHash.update(message, offset, 4 + length);
    }

    private byte[] encodeTransportParams() {
        return this.localParameters.encode(this.quicVersion, this.clientMode, offersCompatibleVersion(), this.sourceConnectionId, this.originalDestinationCid, this.retrySourceConnectionId);
    }
}
