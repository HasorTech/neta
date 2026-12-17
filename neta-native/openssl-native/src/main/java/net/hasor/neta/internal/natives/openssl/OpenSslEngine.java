/*
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.internal.natives.openssl;
import java.io.ByteArrayInputStream;
import java.lang.ref.Cleaner;
import java.nio.ByteBuffer;
import java.nio.ReadOnlyBufferException;
import java.nio.charset.StandardCharsets;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;
import java.util.function.Supplier;
import javax.net.ssl.*;
import javax.net.ssl.SSLEngineResult.HandshakeStatus;
import javax.net.ssl.SSLEngineResult.Status;
import net.hasor.cobble.JsseUtils;
import net.hasor.cobble.NetworkUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.logging.Logger;

/** Native OpenSSL engine used by Neta's TLS and DTLS pipelines. */
public final class OpenSslEngine extends SSLEngine implements AutoCloseable {
    private static final Logger                         logger                = Logger.getLogger(OpenSslEngine.class);
    static final         int                            APPLICATION_SIZE      = 16 * 1024;
    static final         int                            PACKET_SIZE           = APPLICATION_SIZE + 2048;
    private static final int                            DTLS_APPLICATION_SIZE = 1100;
    private static final Cleaner                        CLEANER               = Cleaner.create();
    private final        Function<List<String>, String> alpnSelector;
    private final        Supplier<String>               endpointAlgorithm;
    private final        Supplier<String>               expectedSni;
    private final        OpenSslSettings                settings;
    private final        OpenSslSession                 session;
    private final        OpenSslSession                 handshakeSession;
    private final        Cleaner.Cleanable              cleanup;
    private final        ByteBuffer                     scratch               = ByteBuffer.allocateDirect(PACKET_SIZE);
    private              long                           handle;
    private              X509Certificate[]              localCertificates;
    private              boolean                        started;
    private              boolean                        handshaking;
    private              boolean                        ready;
    private              boolean                        inboundClosed;
    private              boolean                        verifyingPeer;
    private              boolean                        outboundClosing;
    private              boolean                        outboundClosed;
    private volatile     HandshakeStatus                status                = HandshakeStatus.NOT_HANDSHAKING;
    private volatile     String                         applicationProtocol   = "";

    OpenSslEngine(OpenSslSettings settings, Function<List<String>, String> alpnSelector, Supplier<String> endpointAlgorithm, Supplier<String> expectedSni) throws SSLException {
        super(settings.peerHost(), settings.peerPort());
        this.alpnSelector = alpnSelector;
        this.endpointAlgorithm = endpointAlgorithm;
        this.expectedSni = expectedSni;
        this.settings = settings;
        this.session = new OpenSslSession(this);
        this.handshakeSession = new OpenSslSession(this);
        long nativeHandle = OpenSslNative.create(this, settings.isClient(), settings.isDatagram(), settings.versions(), settings.clientAuth(), settings.legacyCiphers(), settings.tls13Ciphers(), settings.sni(), settings.alpn());
        try {
            this.localCertificates = settings.installIdentity(nativeHandle);
        } catch (SSLException | RuntimeException failure) {
            OpenSslNative.release(nativeHandle);
            throw failure;
        }
        this.handle = nativeHandle;
        this.cleanup = CLEANER.register(this, new Releaser(nativeHandle));
    }

    @Override
    public synchronized void beginHandshake() throws SSLException {
        if (this.inboundClosed || this.outboundClosing || this.handle == 0) {
            throw new SSLException("The OpenSSL engine is closing");
        }
        if (!this.started) {
            this.started = true;
            this.handshaking = true;
            this.status = this.getUseClientMode() ? HandshakeStatus.NEED_WRAP : HandshakeStatus.NEED_UNWRAP;
        } else if (!this.handshaking) {
            String protocol = this.session.getProtocol();
            if (!StringUtils.equals(OpenSslSettings.TLS_12, protocol) && !StringUtils.equals(OpenSslSettings.DTLS_12, protocol)) {
                throw new SSLException("OpenSSL renegotiation requires TLS or DTLS 1.2");
            }
            OpenSslNative.renegotiate(this.handle);
            this.handshaking = true;
            this.status = HandshakeStatus.NEED_WRAP;
        }
    }

    public synchronized void updateKeys() throws SSLException {
        if (this.handle == 0 || !this.ready || this.inboundClosed || this.outboundClosing || this.status != HandshakeStatus.NOT_HANDSHAKING) {
            throw new IllegalStateException("OpenSSL key updates require an idle TLS engine");
        }
        if (!StringUtils.equals(OpenSslSettings.TLS_13, this.session.getProtocol())) {
            throw new UnsupportedOperationException("OpenSSL key updates require TLS 1.3");
        }

        OpenSslNative.updateKeys(this.handle);
        this.advanceHandshake();
        this.refreshStatus();
    }

    @Override
    public synchronized SSLEngineResult wrap(ByteBuffer[] sources, int offset, int length, ByteBuffer target) throws SSLException {
        Objects.checkFromIndexSize(offset, length, sources.length);
        if (target.isReadOnly()) {
            throw new ReadOnlyBufferException();
        }
        if (this.handle == 0 || this.outboundClosed) {
            return result(Status.CLOSED, this.status, 0, 0);
        }
        if (!this.started) {
            this.beginHandshake();
        }

        int consumed = 0;
        if (OpenSslNative.pendingOutput(this.handle) == 0) {
            if (this.outboundClosing) {
                // Before the initial handshake completes there is no session to shut down.
                // OpenSSL rejects SSL_shutdown in this state, even after draining ClientHello.
                if (!this.ready && (OpenSslNative.state(this.handle) & 1) == 0) {
                    this.outboundClosed = true;
                    this.status = HandshakeStatus.NOT_HANDSHAKING;
                    return result(Status.CLOSED, this.status, 0, 0);
                }
                OpenSslNative.shutdown(this.handle);
            } else if (this.handshaking) {
                if (this.status == HandshakeStatus.NEED_UNWRAP) {
                    return result(Status.OK, this.status, 0, 0);
                }
                this.advanceHandshake();
            } else {
                int limit = this.settings.isDatagram() ? DTLS_APPLICATION_SIZE : APPLICATION_SIZE;
                this.scratch.clear();
                this.scratch.limit(limit);
                for (int i = offset; i < offset + length && this.scratch.hasRemaining(); i++) {
                    ByteBuffer part = sources[i].duplicate();
                    part.limit(part.position() + Math.min(part.remaining(), this.scratch.remaining()));
                    this.scratch.put(part);
                }
                int amount = this.scratch.position();
                if (amount > 0) {
                    int written = OpenSslNative.transfer(this.handle, OpenSslNative.WRITE_PLAINTEXT, this.scratch, 0, amount);
                    if (written > 0) {
                        consumed = written;
                        this.advance(sources, offset, length, written);
                    }
                }
            }
        }
        return this.drain(target, consumed);
    }

    private SSLEngineResult drain(ByteBuffer target, int consumed) throws SSLException {
        int pending = OpenSslNative.pendingOutput(this.handle);
        int available = target.remaining();
        boolean overflow = pending > 0 && (available == 0 || (this.settings.isDatagram() && available < pending));
        if (overflow) {
            this.status = HandshakeStatus.NEED_WRAP;
            return result(Status.BUFFER_OVERFLOW, this.status, consumed, 0);
        }
        int produced = pending == 0 ? 0 : this.transfer(OpenSslNative.DRAIN_CIPHERTEXT, target, Math.min(available, pending), true);
        HandshakeStatus updated = this.refreshStatus();
        return result(this.outboundClosed ? Status.CLOSED : Status.OK, updated, consumed, produced);
    }

    @Override
    public synchronized SSLEngineResult unwrap(ByteBuffer input, ByteBuffer[] targets, int offset, int length) throws SSLException {
        Objects.checkFromIndexSize(offset, length, targets.length);
        for (int i = offset; i < offset + length; i++) {
            if (targets[i].isReadOnly()) {
                throw new ReadOnlyBufferException();
            }
        }
        if (this.handle == 0 || this.inboundClosed) {
            return result(Status.CLOSED, this.status, 0, 0);
        }
        if (!this.started) {
            this.beginHandshake();
        }
        if (this.status == HandshakeStatus.NEED_WRAP) {
            return result(Status.OK, this.status, 0, 0);
        }

        int payload = this.ciphertextLength(input);
        if (payload < 0) {
            return result(Status.BUFFER_UNDERFLOW, this.status, 0, 0);
        }
        int applicationLimit = this.applicationBufferSize();
        int capacity = 0;
        for (int i = offset; i < offset + length && capacity < applicationLimit; i++) {
            capacity += Math.min(applicationLimit, targets[i].remaining());
        }
        if (!this.handshaking && capacity < applicationLimit) {
            return result(Status.BUFFER_OVERFLOW, this.status, 0, 0);
        }
        int consumed = payload == 0 ? 0 : this.transfer(OpenSslNative.FEED_CIPHERTEXT, input, payload, false);
        int produced = 0;
        if (this.handshaking && !this.ready) {
            this.advanceHandshake();
        } else {
            // SSL_read also receives peer-initiated handshakes and advances an in-place renegotiation.
            produced = this.readPlaintext(targets, offset, length, Math.min(capacity, applicationLimit));
        }

        HandshakeStatus updated = this.refreshStatus();
        return result(this.inboundClosed ? Status.CLOSED : Status.OK, updated, consumed, produced);
    }

    private int readPlaintext(ByteBuffer[] targets, int offset, int length, int capacity) throws SSLException {
        int produced = 0;
        while (produced < capacity) {
            int count = OpenSslNative.transfer(this.handle, OpenSslNative.READ_PLAINTEXT, this.scratch, produced, capacity - produced);
            if (count <= 0) {
                break;
            }
            produced += count;
            // One UDP datagram can contain several DTLS records. TLS input arrives one record at a time.
            if (!this.settings.isDatagram()) {
                break;
            }
        }

        this.scratch.position(0).limit(produced);
        for (int i = offset; i < offset + length && this.scratch.hasRemaining(); i++) {
            ByteBuffer part = this.scratch.duplicate();
            part.limit(part.position() + Math.min(part.remaining(), targets[i].remaining()));
            targets[i].put(part);
            this.scratch.position(part.position());
        }
        return produced;
    }

    int applicationBufferSize() {
        return this.settings.isDatagram() ? PACKET_SIZE : APPLICATION_SIZE;
    }

    private int ciphertextLength(ByteBuffer input) throws SSLException {
        if (!input.hasRemaining()) {
            return 0;
        }
        if (this.settings.isDatagram()) {
            if (input.remaining() > PACKET_SIZE) {
                throw new SSLException("DTLS datagram exceeds the encrypted packet buffer");
            }
            return input.remaining();
        }
        if (input.remaining() < 5) {
            return -1;
        }
        int start = input.position();
        int record = 5 + (Byte.toUnsignedInt(input.get(start + 3)) << 8) + Byte.toUnsignedInt(input.get(start + 4));
        if (record > PACKET_SIZE) {
            throw new SSLException("TLS record exceeds the encrypted packet buffer");
        }
        return input.remaining() < record ? -1 : record;
    }

    private int transfer(int direction, ByteBuffer data, int size, boolean output) throws SSLException {
        int position = data.position();
        if (data.isDirect()) {
            int count = OpenSslNative.transfer(this.handle, direction, data, position, size);
            data.position(position + count);
            return count;
        }
        this.scratch.clear();
        if (!output) {
            ByteBuffer view = data.duplicate();
            view.limit(position + size);
            this.scratch.put(view);
        }
        int count = OpenSslNative.transfer(this.handle, direction, this.scratch, 0, size);
        if (output) {
            this.scratch.position(0).limit(count);
            data.put(this.scratch);
        } else {
            data.position(position + count);
        }
        return count;
    }

    private void advance(ByteBuffer[] sources, int offset, int length, int consumed) {
        for (int i = offset; i < offset + length && consumed > 0; i++) {
            int count = Math.min(consumed, sources[i].remaining());
            sources[i].position(sources[i].position() + count);
            consumed -= count;
        }
    }

    private void advanceHandshake() throws SSLException {
        try {
            OpenSslNative.handshake(this.handle);
        } catch (SSLHandshakeException failure) {
            throw failure;
        } catch (SSLException failure) {
            throw handshakeFailure(failure.getMessage(), failure);
        }
    }

    private HandshakeStatus refreshStatus() throws SSLException {
        int state = OpenSslNative.state(this.handle);
        boolean initialized = (state & 1) != 0;
        this.inboundClosed |= (state & 2) != 0;
        if (OpenSslNative.pendingOutput(this.handle) > 0) {
            this.handshaking |= !initialized && !this.inboundClosed && !this.outboundClosing;
            this.status = HandshakeStatus.NEED_WRAP;
            return this.status;
        }
        this.outboundClosed = (state & 4) != 0;
        if (!initialized && !this.outboundClosing && !this.inboundClosed) {
            this.handshaking = true;
            this.status = HandshakeStatus.NEED_UNWRAP;
            return this.status;
        }
        this.status = HandshakeStatus.NOT_HANDSHAKING;
        if (initialized && this.handshaking) {
            this.updateSession();
            this.ready = true;
            this.handshaking = false;
            return HandshakeStatus.FINISHED;
        }
        return this.status;
    }

    private void updateSession() throws SSLException {
        this.session.negotiated(OpenSslNative.sessionValue(this.handle, 0), OpenSslNative.sessionValue(this.handle, 1), OpenSslNative.sessionValue(this.handle, 2), decode(OpenSslNative.peerCertificates(this.handle)), this.localCertificates);
        byte[] selected = OpenSslNative.applicationProtocol(this.handle);
        // A renegotiation that omits ALPN leaves the connection's application protocol in place.
        if (selected.length > 0) {
            this.applicationProtocol = new String(selected, StandardCharsets.UTF_8);
        }
    }

    private void logKeyUpdate(int sent, int received) {
        String peer = this.getPeerHost() + ":" + this.getPeerPort();
        if (sent > 0) {
            logger.info("TLS 1.3 send keys updated, provider=OpenSSL, peer=" + peer + ", count=" + sent);
        }
        if (received > 0) {
            logger.info("TLS 1.3 receive keys updated, provider=OpenSSL, peer=" + peer + ", count=" + received);
        }
    }

    private void verifyPeer(byte[][] encoded, boolean requiresKeyEncipherment) throws SSLException {
        this.verifyingPeer = true;
        try {
            X509Certificate[] chain = decode(encoded);
            if (chain.length == 0) {
                throw new SSLHandshakeException("OpenSSL peer certificate chain is empty");
            }
            this.handshakeSession.negotiated(OpenSslNative.sessionValue(this.handle, 0), OpenSslNative.sessionValue(this.handle, 1), OpenSslNative.sessionValue(this.handle, 2), chain, this.localCertificates);
            var trust = this.settings.trustManager();
            if (this.getUseClientMode()) {
                String auth = requiresKeyEncipherment ? "RSA" : "UNKNOWN";
                if (trust instanceof X509ExtendedTrustManager extended) {
                    extended.checkServerTrusted(chain, auth, this);
                } else {
                    trust.checkServerTrusted(chain, auth);
                }
                if (StringUtils.equalsIgnoreCase("HTTPS", this.endpointAlgorithm.get()) && !JsseUtils.matchesCertificateIdentity(chain[0], this.getPeerHost())) {
                    throw new SSLHandshakeException("No HTTPS subject alternative name matches " + this.getPeerHost());
                }
            } else {
                String auth = chain[0].getPublicKey().getAlgorithm();
                if (trust instanceof X509ExtendedTrustManager extended) {
                    extended.checkClientTrusted(chain, auth, this);
                } else {
                    trust.checkClientTrusted(chain, auth);
                }
            }
        } catch (CertificateException | java.io.IOException | RuntimeException failure) {
            throw handshakeFailure("OpenSSL peer certificate verification failed", failure);
        } finally {
            this.verifyingPeer = false;
        }
    }

    private boolean acceptSni(String name) throws SSLException {
        String ascii;
        try {
            ascii = new SNIHostName(name).getAsciiName();
        } catch (IllegalArgumentException malformed) {
            return false;
        }
        try {
            String expected = this.expectedSni.get();
            if (StringUtils.isNotEmpty(expected) && !StringUtils.equalsIgnoreCase(StringUtils.removeEnd(NetworkUtils.toDNSAscii(expected), "."), ascii)) {
                return false;
            }
            if (!this.getUseClientMode()) {
                X509Certificate[] selected = this.settings.selectServerIdentity(this.handle, ascii);
                if (selected != null) {
                    this.localCertificates = selected;
                }
            }
            return true;
        } catch (RuntimeException failure) {
            throw handshakeFailure("OpenSSL SNI selection failed", failure);
        }
    }

    private int selectAlpn(byte[] offered) throws SSLHandshakeException {
        List<String> protocols = new ArrayList<>();
        List<Integer> offsets = new ArrayList<>();
        for (int offset = 0; offset < offered.length; ) {
            int length = Byte.toUnsignedInt(offered[offset]);
            if (length == 0 || length >= offered.length - offset) {
                return -2;
            }
            offsets.add(offset);
            protocols.add(new String(offered, offset + 1, length, StandardCharsets.UTF_8));
            offset += length + 1;
        }
        String selected;
        try {
            selected = this.alpnSelector.apply(List.copyOf(protocols));
        } catch (RuntimeException failure) {
            throw handshakeFailure("OpenSSL ALPN selection failed", failure);
        }
        // An empty selector result intentionally leaves ALPN unnegotiated.
        if (StringUtils.isEmpty(selected)) {
            return -1;
        }
        int index = protocols.indexOf(selected);
        return index < 0 ? -2 : offsets.get(index);
    }

    private static SSLHandshakeException handshakeFailure(String message, Throwable cause) {
        var failure = new SSLHandshakeException(message);
        failure.initCause(cause);
        return failure;
    }

    private static X509Certificate[] decode(byte[][] encoded) throws SSLException {
        try {
            CertificateFactory factory = CertificateFactory.getInstance("X.509");
            X509Certificate[] certificates = new X509Certificate[encoded.length];
            for (int i = 0; i < encoded.length; i++) {
                certificates[i] = (X509Certificate) factory.generateCertificate(new ByteArrayInputStream(encoded[i]));
            }
            return certificates;
        } catch (CertificateException failure) {
            throw new SSLException("Decode OpenSSL peer certificates", failure);
        }
    }

    private static SSLEngineResult result(Status status, HandshakeStatus handshake, int consumed, int produced) {
        return new SSLEngineResult(status, handshake, consumed, produced);
    }

    public boolean isDatagram() {
        return this.settings.isDatagram();
    }

    /** Time until the next DTLS timer fires, or a negative value when idle. */
    public synchronized long retransmissionDelayNanos() {
        return this.handle == 0 || !this.isDatagram() ? -1 : OpenSslNative.timeoutNanos(this.handle);
    }

    /** Processes an expired DTLS timer and prepares records for wrap. */
    public synchronized void retransmit() throws SSLException {
        if (this.handle != 0 && this.isDatagram() && !this.outboundClosing) {
            OpenSslNative.handleTimeout(this.handle);
            if (OpenSslNative.pendingOutput(this.handle) > 0) {
                this.status = HandshakeStatus.NEED_WRAP;
            }
        }
    }

    @Override
    public synchronized void close() {
        if (this.handle != 0) {
            this.handle = 0;
            this.cleanup.clean();
        }
    }

    @Override
    public Runnable getDelegatedTask() {
        return null;
    }

    @Override
    public synchronized void closeInbound() throws SSLException {
        if (!this.inboundClosed) {
            this.inboundClosed = true;
            if (this.started) {
                throw new SSLException("closing inbound before receiving peer's close_notify");
            }
        }
    }

    @Override
    public synchronized boolean isInboundDone() {
        return this.inboundClosed || this.handle == 0;
    }

    @Override
    public synchronized void closeOutbound() {
        this.outboundClosing = true;
        this.status = HandshakeStatus.NEED_WRAP;
    }

    @Override
    public synchronized boolean isOutboundDone() {
        return this.outboundClosed || this.handle == 0;
    }

    @Override
    public String[] getSupportedCipherSuites() {
        return this.getEnabledCipherSuites();
    }

    @Override
    public String[] getEnabledCipherSuites() {
        return this.settings.ciphers();
    }

    @Override
    public void setEnabledCipherSuites(String[] suites) {
        if (!Arrays.equals(suites, this.getEnabledCipherSuites())) {
            throw new IllegalArgumentException("Configure OpenSSL cipher suites through SslConfig");
        }
    }

    @Override
    public String[] getSupportedProtocols() {
        return this.isDatagram() ? new String[] { OpenSslSettings.DTLS_12 } : new String[] { OpenSslSettings.TLS_12, OpenSslSettings.TLS_13 };
    }

    @Override
    public String[] getEnabledProtocols() {
        return this.settings.protocols();
    }

    @Override
    public void setEnabledProtocols(String[] protocols) {
        if (!Arrays.equals(protocols, this.getEnabledProtocols())) {
            throw new IllegalArgumentException("Configure OpenSSL protocols through SslConfig");
        }
    }

    @Override
    public synchronized SSLSession getHandshakeSession() {
        return this.handshaking || this.verifyingPeer ? this.handshakeSession : null;
    }

    @Override
    public SSLSession getSession() {
        return this.session;
    }

    @Override
    public HandshakeStatus getHandshakeStatus() {
        return this.status;
    }

    @Override
    public String getApplicationProtocol() {
        return this.applicationProtocol;
    }

    @Override
    public boolean getUseClientMode() {
        return this.settings.isClient();
    }

    @Override
    public void setUseClientMode(boolean client) {
        if (client != this.getUseClientMode()) {
            throw new IllegalArgumentException("The channel establishes the OpenSSL client role");
        }
    }

    @Override
    public boolean getNeedClientAuth() {
        return this.settings.clientAuth() == 2;
    }

    @Override
    public void setNeedClientAuth(boolean need) {
        if (need != this.getNeedClientAuth()) {
            throw new IllegalArgumentException("Configure OpenSSL client authentication through SslConfig");
        }
    }

    @Override
    public boolean getWantClientAuth() {
        return this.settings.clientAuth() == 1;
    }

    @Override
    public void setWantClientAuth(boolean want) {
        if (want != this.getWantClientAuth()) {
            throw new IllegalArgumentException("Configure OpenSSL client authentication through SslConfig");
        }
    }

    @Override
    public boolean getEnableSessionCreation() {
        return true;
    }

    @Override
    public void setEnableSessionCreation(boolean enabled) {
        if (!enabled) {
            throw new IllegalArgumentException("OpenSSL requires creation of a session");
        }
    }

    @Override
    public SSLParameters getSSLParameters() {
        SSLParameters parameters = super.getSSLParameters();
        parameters.setEndpointIdentificationAlgorithm(this.endpointAlgorithm.get());
        if (this.getUseClientMode() && this.settings.sni() != null) {
            parameters.setServerNames(List.of(new SNIHostName(this.settings.sni())));
        } else if (!this.getUseClientMode()) {
            parameters.setServerNames(this.session.getRequestedServerNames());
        }
        return parameters;
    }

    private record Releaser(long handle) implements Runnable {

        @Override
        public void run() {
            OpenSslNative.release(this.handle);
        }
    }
}
