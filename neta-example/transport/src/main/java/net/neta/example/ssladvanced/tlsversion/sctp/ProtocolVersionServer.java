/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.ssladvanced.tlsversion.sctp;
import java.net.InetSocketAddress;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.sctp.SctpProvider;
import net.hasor.neta.channel.transport.sctp.SctpSoConfig;
import net.hasor.neta.codec.SctpMessageByteBufDuplex;
import net.hasor.neta.codec.ssl.*;
import net.neta.example.ssl.SslExampleSupport;

/** SCTP TLS 版本服务端。 */
public class ProtocolVersionServer {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager()) {
            neta.subscribeEvent(payload -> {
                return payload.getEvent().getEventType() == SslHandshakeEvent.class;
            }, SubscribeMode.SYNC, payload -> {
                SslHandshakeEvent handshake = (SslHandshakeEvent) payload.getEvent().getData();
                if (handshake.isComplete()) {
                    var ssl = handshake.context();
                    System.out.println("Negotiated TLS version = " + ssl.getProtocol() + ", endpoint = " + ssl.getChannel().getLocalAddr());
                }
            });

            bind(neta, 9312, SslProtocol.TLS_v1_3);
            bind(neta, 10312, SslProtocol.TLS_v1_2);

            System.in.read();
        }
    }

    private static void bind(NetManager neta, int port, String version) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", port);
        SslConfig sslConfig = createSslConfig(version);
        SctpSoConfig soConfig = SctpProvider.newConfig();

        //
        ProtoInitializer initializer = ctx -> {
            ctx.addLast(new SctpMessageByteBufDuplex());
            ctx.addLast("ssl", new SslDuplex(sslConfig));
        };

        var listener = neta.bind(address, initializer, soConfig);
        System.out.println(SslExampleSupport.listeningMessage(listener, "SCTP", sslConfig) + ", configured TLS version = " + version);
    }

    private static SslConfig createSslConfig(String version) {
        SslConfig sslConfig = new SslConfig();
        sslConfig.setAuthType(SslAuthKeyType.PEM);
        sslConfig.setPemCertChain("ssl/server.crt");
        sslConfig.setPemPrivate("ssl/server.pem");
        sslConfig.setProtocols(new String[] { version });
        return sslConfig;
    }
}
