/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.ssladvanced.alpn.sctp;
import java.net.InetSocketAddress;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.sctp.SctpProvider;
import net.hasor.neta.channel.transport.sctp.SctpSoConfig;
import net.hasor.neta.codec.SctpMessageByteBufDuplex;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import net.hasor.neta.codec.ssl.SslHandshakeEvent;
import net.neta.example.ssl.SslExampleSupport;

/** SCTP ALPN 协商服务端。 */
public class AlpnServer {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 9310);
        SslConfig sslConfig = createSslConfig();
        SctpSoConfig soConfig = SctpProvider.newConfig();

        //
        ProtoInitializer initializer = ctx -> {
            ctx.addLast(new SctpMessageByteBufDuplex());
            ctx.addLast("ssl", new SslDuplex(sslConfig));
        };

        //
        try (NetManager neta = new NetManager()) {
            neta.subscribeEvent(payload -> {
                return payload.getEvent().getEventType() == SslHandshakeEvent.class;
            }, SubscribeMode.SYNC, payload -> {
                SslHandshakeEvent handshake = (SslHandshakeEvent) payload.getEvent().getData();
                if (handshake.isComplete()) {
                    System.out.println("ALPN = " + handshake.context().getApplicationProtocol());
                }
            });

            var listener = neta.bind(address, initializer, soConfig);
            System.out.println(SslExampleSupport.listeningMessage(listener, "SCTP", sslConfig));
            System.in.read();
        }
    }

    private static SslConfig createSslConfig() {
        SslConfig sslConfig = new SslConfig();
        sslConfig.setAuthType(SslAuthKeyType.PEM);
        sslConfig.setPemCertChain("ssl/server.crt");
        sslConfig.setPemPrivate("ssl/server.pem");
        sslConfig.setAppProtocol(new String[] { "neta-echo", "neta-demo" });
        return sslConfig;
    }
}
