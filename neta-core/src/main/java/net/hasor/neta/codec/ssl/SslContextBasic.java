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
import java.security.GeneralSecurityException;
import java.security.cert.Certificate;
import java.util.List;
import javax.net.ssl.*;
import net.hasor.cobble.JsseUtils;
import net.hasor.cobble.NetworkUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.SoChannel;

/**
 * Holds channel configuration, the provider SSL context and negotiated-session queries.
 * <p>{@link SslHandle} owns TLS execution: handshake and transfer state, plaintext switching,
 * backpressure recovery, failure handling and resource disposal. {@link SslDuplex} sends
 * pipeline callbacks directly to that handle. This context exposes session queries and
 * application-requested TLS mode changes.
 * <p><b>Subclass responsibility:</b> concrete subclasses (for example {@link JdkSslContext})
 * must implement:
 * <ul>
 *   <li>{@link #createSSLContext(String[])} — create the
 *       {@link javax.net.ssl.SSLContext} with the appropriate key/trust material.</li>
 *   <li>{@link #configSslEngine(javax.net.ssl.SSLContext, javax.net.ssl.SSLEngine)} —
 *       configure cipher suites, protocols, and SNI on the freshly created engine.</li>
 * </ul>
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-10-20
 * @see JdkSslContext
 * @see SslHandle
 * @see SslConfig
 */
public abstract class SslContextBasic implements SslContext {
    private final   SoChannel<?>  channel;
    protected final long          channelId;
    protected final ProtoContext  protoCtx;
    //
    protected final SslConfig     sslConfig;
    private final   boolean       clientMode;
    private final   SSLContext    sslContext;
    private final   SslEngineWrap sslEngine;
    private final   SslHandle     sslHandler;

    protected SslContextBasic(SoChannel<?> channel, String stackName, SslConfig config, ProtoContext protoCtx, boolean clientMode) throws Exception {
        this.channel = channel;
        this.channelId = channel.getChannelId();
        this.protoCtx = protoCtx;
        this.clientMode = clientMode;

        this.sslConfig = config;
        this.sslContext = this.createSSLContext(this.sslConfig.getProtocols());
        this.sslEngine = new SslEngineWrap(this.channelId, () -> this.configSslEngine(this.sslContext, this.createEngine()));
        this.sslHandler = new SslHandle(this.channelId, protoCtx, this, this.sslEngine);
    }

    /** The per-channel runtime used by {@link SslDuplex} for pipeline callbacks. */
    SslHandle getHandle() {
        return this.sslHandler;
    }

    private SSLEngine createEngine() {
        if (!this.clientMode) {
            return this.sslContext.createSSLEngine();
        }

        String host = this.sslConfig.getPeerHost();
        int port = -1;
        if (this.channel.getRemoteAddr() instanceof InetSocketAddress remote) {
            port = remote.getPort();
            if (StringUtils.isEmpty(host)) {
                host = remote.getHostString();
            }
        }

        if (StringUtils.isEmpty(host)) {
            return this.sslContext.createSSLEngine();
        }

        if (!JsseUtils.isIpHost(host)) {
            host = NetworkUtils.toDNSAscii(host);
        }
        if (host.startsWith("[") && host.endsWith("]")) {
            host = host.substring(1, host.length() - 1);
        } else {
            host = StringUtils.removeEnd(host, ".");
        }

        return this.sslContext.createSSLEngine(host, port);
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
            return null;
        }

        String protocol = engine.getSession().getProtocol();
        return StringUtils.equalsIgnoreCase("NONE", protocol) ? null : protocol;
    }

    /**
     * Returns the cipher suite of an established TLS session.
     * @return the negotiated JSSE cipher suite, or {@code null} before TLS is ready
     */
    public String getCipherSuite() {
        SSLEngine engine = this.sslEngine.unwrap();
        return engine != null && this.isReady() ? engine.getSession().getCipherSuite() : null;
    }

    @Override
    public Certificate[] getPeerCertificates() throws SSLPeerUnverifiedException {
        if (!this.isReady()) {
            throw new SSLPeerUnverifiedException("TLS session is not ready");
        } else {
            return this.sslEngine.unwrap().getSession().getPeerCertificates().clone();
        }
    }

    @Override
    public Certificate[] getLocalCertificates() {
        if (!this.isReady()) {
            return new Certificate[0];
        } else {
            Certificate[] certificates = this.sslEngine.unwrap().getSession().getLocalCertificates();
            return certificates == null ? new Certificate[0] : certificates.clone();
        }
    }

    @Override
    public String getApplicationProtocol() {
        SSLEngine engine = this.sslEngine.unwrap();
        if (engine != null && JdkAlpnSslUtils.supportsAlpn()) {
            String appProtocol = JdkAlpnSslUtils.getApplicationProtocol(engine);
            if (StringUtils.isNotEmpty(appProtocol)) {
                return appProtocol;
            }
        }
        return null;
    }

    @Override
    public String getPeerHost() {
        return this.sslEngine.getPeerHost();
    }

    @Override
    public int getPeerPort() {
        return this.sslEngine.getPeerPort();
    }

    @Override
    public String getSniHostName() {
        // On server side: read the SNI from the client's TLS handshake via ExtendedSSLSession
        SSLEngine engine = this.sslEngine.unwrap();
        if (engine != null) {
            SSLSession session = engine.getHandshakeSession();
            if (session == null) {
                session = engine.getSession();
            }

            if (session instanceof ExtendedSSLSession) {
                List<SNIServerName> serverNames = ((ExtendedSSLSession) session).getRequestedServerNames();
                if (serverNames != null) {
                    for (SNIServerName sn : serverNames) {
                        if (sn.getType() == StandardConstants.SNI_HOST_NAME && sn instanceof SNIHostName) {
                            return ((SNIHostName) sn).getAsciiName();
                        }
                    }
                }
            }
        }
        // Fallback: return configured SNI host name
        String configured = this.sslConfig.getSniHostName();
        if (StringUtils.isNotBlank(configured)) {
            return configured;
        }

        return null;
    }

    @Override
    public SslCertConfig getConfig() {
        return this.sslConfig;
    }

    /** create SSLContext */
    protected abstract SSLContext createSSLContext(String[] protocol) throws GeneralSecurityException, IOException;

    /** create SSLEngine */
    protected abstract SSLEngine configSslEngine(SSLContext sslContext, SSLEngine engine) throws IOException;

    @Override
    public void closeSSL() {
        this.sslHandler.closeSSL();
    }

    @Override
    public void openSSL() {
        this.sslHandler.openSSL();
    }
}
