/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.security.cert.Certificate;
import javax.net.ssl.SSLPeerUnverifiedException;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.SoChannel;
import net.hasor.neta.channel.transport.quic.tls.QuicTlsEngine;
import net.hasor.neta.codec.ssl.SslCertConfig;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslProtocol;

/**
 * Public {@link SslContext} view exposed by a QUIC connection after the handshake completes.
 * <p>This object wraps the TLS metadata produced by {@link QuicTlsEngine}, such as certificate configuration,
 * negotiated ALPN, peer host information, and SNI. It is not a general online TLS controller like a streaming
 * SSL codec; QUIC packet protection is handled by the connection runtime, while this type mainly provides a
 * read-only access point for the application layer.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2025-01-01
 */
public class QuicSslContext implements SslContext {
    private final    SoChannel<?>  channel;
    private final    SslCertConfig certConfig;
    private final    boolean       clientMode;
    private final    String        negotiatedAlpn;
    private final    String        peerHost;
    private final    int           peerPort;
    private final    String        cipherSuite;
    private final    String        sniHostName;    // SNI server_name extracted during the TLS handshake phase
    private final    Certificate[] peerCertificates;
    private final    Certificate[] localCertificates;
    private volatile boolean       ready;

    /**
     * Creates the SSL context view from a completed QUIC handshake result.
     */
    QuicSslContext(SoChannel<?> channel, SslCertConfig certConfig, boolean clientMode, SocketAddress remote, QuicTlsEngine tlsEngine) {
        this.channel = channel;
        this.certConfig = certConfig;
        this.clientMode = clientMode;
        this.negotiatedAlpn = tlsEngine.getNegotiatedAlpn();
        this.cipherSuite = tlsEngine.negotiatedCipher().name();
        this.sniHostName = tlsEngine.getPeerSniHost();

        // The client's verified reference name can differ from the name sent in SNI.
        String host = clientMode ? tlsEngine.getPeerHost() : null;
        if (remote instanceof InetSocketAddress inet) {
            this.peerHost = host != null ? host : inet.getHostString();
            this.peerPort = inet.getPort();
        } else {
            this.peerHost = host != null || remote == null ? host : remote.toString();
            this.peerPort = 0;
        }

        Certificate[] peerCertificates = tlsEngine.getPeerCertChain();
        Certificate[] localCertificates = tlsEngine.getLocalCertChain();
        this.peerCertificates = peerCertificates == null ? new Certificate[0] : peerCertificates.clone();
        this.localCertificates = localCertificates == null ? new Certificate[0] : localCertificates.clone();
        this.ready = true;
    }

    /**
     * Returns the certificate configuration.
     */
    @Override
    public SslCertConfig getConfig() {
        return this.certConfig;
    }

    /**
     * Returns the associated channel object.
     */
    @Override
    public SoChannel<?> getChannel() {
        return this.channel;
    }

    /**
     * Returns whether the current context is operating in server mode.
     */
    @Override
    public boolean isServer() {
        return !this.clientMode;
    }

    /**
     * Returns whether the current context is operating in client mode.
     */
    @Override
    public boolean isClient() {
        return this.clientMode;
    }

    /**
     * Returns whether the SSL context is in a usable state.
     */
    @Override
    public boolean isReady() {
        return this.ready;
    }

    /** This view is constructed after the QUIC engine's TLS-1.3-only handshake completes. */
    @Override
    public String getProtocol() {
        return SslProtocol.TLS_v1_3;
    }

    @Override
    public String getCipherSuite() {
        return this.cipherSuite;
    }

    @Override
    public Certificate[] getPeerCertificates() throws SSLPeerUnverifiedException {
        if (!this.ready || this.peerCertificates.length == 0) {
            throw new SSLPeerUnverifiedException("No peer certificates available from a ready QUIC TLS session");
        }
        return this.peerCertificates.clone();
    }

    @Override
    public Certificate[] getLocalCertificates() {
        return this.ready ? this.localCertificates.clone() : new Certificate[0];
    }

    /**
     * Returns the handshake's application-layer protocol metadata, or {@code null} when absent.
     */
    @Override
    public String getApplicationProtocol() {
        return StringUtils.defaultIfEmpty(this.negotiatedAlpn, null);
    }

    /**
     * Returns the peer host name.
     */
    @Override
    public String getPeerHost() {
        return this.peerHost;
    }

    /**
     * Returns the peer port.
     */
    @Override
    public int getPeerPort() {
        return this.peerPort;
    }

    /**
     * Returns the SNI host name from the TLS handshake.
     */
    @Override
    public String getSniHostName() {
        return this.sniHostName;
    }

    /**
     * Closes the SSL flag.
     * <p>For QUIC, this only updates the availability flag; encryption on a live connection cannot actually be turned off.
     */
    @Override
    public void closeSSL() {
        this.ready = false;
    }

    /**
     * Opens the SSL flag.
     * <p>For QUIC, this only restores the availability flag; the real encryption lifecycle is managed by the connection runtime.
     */
    @Override
    public void openSSL() {
        this.ready = true;
    }

    @Override
    public void renegotiate() {
        throw new UnsupportedOperationException("QUIC does not support TLS renegotiation");
    }
}
