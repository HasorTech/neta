/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.ssl;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.security.cert.Certificate;
import java.util.List;
import javax.net.ssl.*;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.SoChannel;

/**
 * Holds channel configuration, the provider SSL context and negotiated-session queries.
 * <p>{@link SslHandle} owns TLS execution: handshake and transfer state, plaintext switching,
 * backpressure recovery, failure handling and resource disposal. {@link SslDuplex} sends
 * pipeline callbacks directly to that handle. This context exposes session queries and
 * application-requested TLS mode changes.
 * Provider implementations supply a configured engine for each handshake lifecycle.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-10-20
 * @see JdkSslContext
 * @see SslHandle
 * @see SslConfig
 */
public abstract class SslContextBasic implements SslContext {
    private final    SoChannel<?>    channel;
    protected final  long            channelId;
    protected final  ProtoContext    protoCtx;
    //
    protected final  SslConfig       sslConfig;
    private final    boolean         clientMode;
    private final    SslEngineWrap   sslEngine;
    private final    SslHandle       sslHandler;
    private volatile SessionMetadata sessionMetadata;

    protected SslContextBasic(SoChannel<?> channel, String stackName, SslConfig config, ProtoContext protoCtx, boolean clientMode) throws Exception {
        this.channel = channel;
        this.channelId = channel.getChannelId();
        this.protoCtx = protoCtx;
        this.clientMode = clientMode;

        this.sslConfig = config;
        this.sslEngine = new SslEngineWrap(this.channelId, this::newEngine);
        this.sslHandler = new SslHandle(this.channelId, protoCtx, stackName, this, this.sslEngine);
    }

    /** The per-channel runtime used by {@link SslDuplex} for pipeline callbacks. */
    SslHandle getHandle() {
        return this.sslHandler;
    }

    void clearSessionMetadata() {
        this.sessionMetadata = null;
    }

    /** Preserve negotiated values for callers that retain this context after the engine is released. */
    void rememberSessionMetadata() {
        this.sessionMetadata = new SessionMetadata(this);
    }

    @Override
    public SoChannel<?> getChannel() {
        return this.channel;
    }

    @Override
    public boolean isServer() {
        return !this.clientMode;
    }

    @Override
    public boolean isClient() {
        return this.clientMode;
    }

    @Override
    public boolean isReady() {
        return this.sslHandler.isReady();
    }

    @Override
    public String getProtocol() {
        SSLEngine engine = this.sslEngine.unwrap();
        if (engine == null) {
            SessionMetadata session = this.sessionMetadata;
            return session == null ? null : session.protocol;
        }

        String protocol = engine.getSession().getProtocol();
        return StringUtils.equalsIgnoreCase("NONE", protocol) ? null : protocol;
    }

    @Override
    public String getCipherSuite() {
        SSLEngine engine = this.sslEngine.unwrap();
        return engine != null && this.isReady() ? engine.getSession().getCipherSuite() : null;
    }

    @Override
    public Certificate[] getPeerCertificates() throws SSLPeerUnverifiedException {
        SSLEngine engine = this.sslEngine.unwrap();
        if (engine == null || !this.isReady()) {
            throw new SSLPeerUnverifiedException("TLS session is not ready");
        }
        return engine.getSession().getPeerCertificates().clone();
    }

    @Override
    public Certificate[] getLocalCertificates() {
        SSLEngine engine = this.sslEngine.unwrap();
        if (engine == null || !this.isReady()) {
            return new Certificate[0];
        }
        Certificate[] certificates = engine.getSession().getLocalCertificates();
        return certificates == null ? new Certificate[0] : certificates.clone();
    }

    @Override
    public String getApplicationProtocol() {
        SSLEngine engine = this.sslEngine.unwrap();
        if (engine == null) {
            SessionMetadata session = this.sessionMetadata;
            return session == null ? null : session.applicationProtocol;
        }
        if (JdkAlpnSslUtils.supportsAlpn()) {
            String appProtocol = JdkAlpnSslUtils.getApplicationProtocol(engine);
            if (StringUtils.isNotEmpty(appProtocol)) {
                return appProtocol;
            }
        }
        return null;
    }

    @Override
    public String getPeerHost() {
        SSLEngine engine = this.sslEngine.unwrap();
        if (engine == null) {
            SessionMetadata session = this.sessionMetadata;
            if (session != null) {
                return session.peerHost;
            }
        } else if (this.clientMode) {
            return engine.getPeerHost();
        }
        var remote = this.channel.getRemoteAddr();
        String host = remote instanceof InetSocketAddress address ? address.getHostString() : remote == null ? null : remote.toString();
        return this.clientMode ? SslCertHelper.resolvePeerHost(this.sslConfig, host) : host;
    }

    @Override
    public int getPeerPort() {
        SSLEngine engine = this.sslEngine.unwrap();
        if (engine != null) {
            return engine.getPeerPort();
        }
        SessionMetadata session = this.sessionMetadata;
        if (session != null) {
            return session.peerPort;
        }
        return this.channel.getRemoteAddr() instanceof InetSocketAddress address ? address.getPort() : -1;
    }

    @Override
    public String getSniHostName() {
        SSLEngine engine = this.sslEngine.unwrap();
        if (engine == null) {
            SessionMetadata session = this.sessionMetadata;
            return session == null ? null : session.sniHostName;
        }

        List<SNIServerName> serverNames;
        if (this.clientMode) {
            serverNames = engine.getSSLParameters().getServerNames();
        } else {
            SSLSession session = engine.getHandshakeSession();
            if (session == null) {
                session = engine.getSession();
            }
            serverNames = session instanceof ExtendedSSLSession extended ? extended.getRequestedServerNames() : engine.getSSLParameters().getServerNames();
        }
        if (serverNames != null) {
            for (SNIServerName name : serverNames) {
                if (name instanceof SNIHostName hostName) {
                    return hostName.getAsciiName();
                }
            }
        }
        return null;
    }

    @Override
    public SslCertConfig getConfig() {
        return this.sslConfig;
    }

    /** Creates a configured per-connection engine. */
    protected abstract SSLEngine newEngine() throws IOException;

    @Override
    public void closeSSL() {
        this.sslHandler.closeSSL();
    }

    @Override
    public void openSSL() {
        this.sslHandler.openSSL();
    }

    @Override
    public void renegotiate() throws SSLException {
        this.sslHandler.renegotiate();
    }

    @Override
    public void updateKeys() throws SSLException {
        this.sslHandler.updateKeys();
    }

    private static final class SessionMetadata {
        private final String protocol;
        private final String applicationProtocol;
        private final String sniHostName;
        private final String peerHost;
        private final int    peerPort;

        private SessionMetadata(SslContextBasic context) {
            this.protocol = context.getProtocol();
            this.applicationProtocol = context.getApplicationProtocol();
            this.sniHostName = context.getSniHostName();
            this.peerHost = context.getPeerHost();
            this.peerPort = context.getPeerPort();
        }
    }
}
