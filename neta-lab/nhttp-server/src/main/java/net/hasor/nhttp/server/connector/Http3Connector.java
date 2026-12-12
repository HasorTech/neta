/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.server.connector;
import java.net.InetSocketAddress;
import java.util.Objects;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.QuicProvider;
import net.hasor.neta.channel.transport.quic.QuicSoConfig;
import net.hasor.neta.channel.transport.quic.QuicTicketPolicy;
import net.hasor.nhttp.server.ServerConfig;

/**
 * HTTP/3 over QUIC (UDP) connector.
 *
 * <p>Installs HTTP/3 on the QUIC connection and a request handler on each request stream.</p>
 *
 * @author 赵永春 (zyc@hasor.net)
 */
public class Http3Connector implements Connector {
    private volatile NetListen         listen;
    private volatile InetSocketAddress localAddress;

    @Override
    public String getProtocol() {
        return "h3";
    }

    @Override
    public void start(NetManager netManager, InetSocketAddress address, ServerConfig config, RequestDispatchCallback callback) throws Exception {
        ProtoInitializer pipeline = PipelineFactory.createHttp3Pipeline(config, callback);
        QuicSoConfig quicConfig = QuicProvider.newConfig();
        quicConfig.setSslConfig(Objects.requireNonNull(config.getSslConfig(), "SSL configuration is required for HTTP/3"));
        quicConfig.setTicketPolicy(QuicTicketPolicy.REJECT);

        this.listen = netManager.bind(address, pipeline, quicConfig);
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
}
