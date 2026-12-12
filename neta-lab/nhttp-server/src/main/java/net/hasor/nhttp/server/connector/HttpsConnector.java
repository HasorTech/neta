/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.server.connector;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.channel.transport.tcp.TcpSoConfig;
import net.hasor.neta.codec.http.websocket.WebSocketHandshakeAuthorizer;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.ServerConfig;

/**
 * HTTPS connector with TLS detection and ALPN-based protocol negotiation.
 *
 * <p>Listens on a single TCP port and handles two connection types detected by
 * examining the first byte of the stream:
 * <ul>
 *   <li><b>TLS</b> (first byte 0x14–0x17) — SslDuplexer → ALPN-route h2 / http/1.1</li>
 *   <li><b>Plaintext HTTP</b> (first byte 0x41–0x5A, uppercase letter) — HttpServerDuplexe →
 *       {@link HttpsRedirectHandler} (301 redirect to https://…)</li>
 *   <li><b>Unknown</b> — connection is closed immediately</li>
 * </ul>
 * ALPN negotiation order: h2 (preferred when {@link ServerConfig#isHttp2Enabled()}) then
 * http/1.1 as fallback.</p>
 *
 * @author 赵永春 (zyc@hasor.net)
 */
public class HttpsConnector implements Connector {
    private final WebSocketHandshakeAuthorizer wsAuthorizer;
    private final TcpSoConfig                  tcpConfig;

    private volatile NetListen         listen;
    private volatile InetSocketAddress localAddress;

    /**
     * @param wsAuthorizer WebSocket authorizer supplied by the container layer;
     *                     may be {@code null} to reject all WebSocket upgrades
     */
    public HttpsConnector(WebSocketHandshakeAuthorizer wsAuthorizer) {
        this(wsAuthorizer, null);
    }

    /** Creates a connector using the supplied TCP transport configuration or the TLS defaults. */
    public HttpsConnector(WebSocketHandshakeAuthorizer wsAuthorizer, TcpSoConfig tcpConfig) {
        this.wsAuthorizer = wsAuthorizer;
        if (tcpConfig == null) {
            tcpConfig = TcpProvider.newConfig();
            // Ciphertext can occupy a slot in the TCP entrance, TLS detector, and TLS decoder.
            tcpConfig.setSwapRcvBuf(32 * 1024);
        }
        this.tcpConfig = tcpConfig;
    }

    @Override
    public String getProtocol() {
        return "https";
    }

    @Override
    public void start(NetManager netManager, InetSocketAddress address, ServerConfig config, RequestDispatchCallback callback) throws Exception {
        SslConfig sslConfig = Objects.requireNonNull(config.getSslConfig(), "SslConfig is required for HttpsConnector");

        configureAlpn(sslConfig, config.isHttp2Enabled());

        ProtoInitializer pipeline = PipelineFactory.createHttpsAlpnPipeline(config, callback, this.wsAuthorizer);
        this.listen = netManager.bind(address, pipeline, this.tcpConfig);
        this.localAddress = (InetSocketAddress) this.listen.getLocalAddr();
    }

    @Override
    public void stop() {
        NetListen l = this.listen;
        if (l != null) {
            l.close();
            this.listen = null;
        }
    }

    @Override
    public InetSocketAddress getLocalAddress() {
        return this.localAddress;
    }

    // -------------------------------------------------------------------------

    private static void configureAlpn(SslConfig sslConfig, boolean http2Enabled) {
        List<String> protocols = new ArrayList<>();
        if (http2Enabled) {
            protocols.add("h2");
        }
        protocols.add("http/1.1");

        sslConfig.setAppProtocol(protocols.toArray(new String[0]));
        sslConfig.setAppProtocolSelector((channel, clientProtocols) -> {
            if (http2Enabled && clientProtocols.contains("h2")) {
                return "h2";
            }
            return "http/1.1";
        });
    }
}
