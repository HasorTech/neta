/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.ssl.quic;
import java.net.InetSocketAddress;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.QuicProvider;
import net.hasor.neta.channel.transport.quic.QuicSoConfig;
import net.hasor.neta.channel.transport.quic.QuicTicketPolicy;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;

/** QUIC 服务端，只完成连接握手。 */
public class TrustHandshakeServer {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 9507);
        QuicSoConfig soConfig = QuicProvider.newConfig();
        soConfig.setSslConfig(createSslConfig());
        soConfig.setTicketPolicy(QuicTicketPolicy.REJECT);

        //
        ProtoInitializer initializer = ctx -> {
        };

        //
        try (NetManager neta = new NetManager()) {
            var listener = neta.bind(address, initializer, soConfig);
            System.out.println("listening on " + listener.getLocalAddr());
            System.in.read();
        }
    }

    private static SslConfig createSslConfig() {
        SslConfig sslConfig = new SslConfig();
        sslConfig.setAuthType(SslAuthKeyType.PEM);
        sslConfig.setPemCertChain("ssl/server.crt");
        sslConfig.setPemPrivate("ssl/server.pem");
        sslConfig.setAppProtocol(new String[] { "neta-echo" });
        return sslConfig;
    }
}
