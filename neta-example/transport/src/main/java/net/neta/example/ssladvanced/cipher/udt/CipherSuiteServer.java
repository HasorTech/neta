/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.ssladvanced.cipher.udt;
import java.net.InetSocketAddress;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.udt.UdtProvider;
import net.hasor.neta.channel.transport.udt.UdtSoConfig;
import net.hasor.neta.codec.UdtMessageByteBufDuplex;
import net.hasor.neta.codec.ssl.*;
import net.neta.example.ssl.SslExampleSupport;

/** UDT 密码套件服务端。 */
public class CipherSuiteServer {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 9414);
        SslConfig sslConfig = createSslConfig();
        UdtSoConfig soConfig = UdtProvider.newConfig();
        soConfig.setMessageMode(true);

        //
        ProtoInitializer initializer = ctx -> {
            ctx.addLast(new UdtMessageByteBufDuplex());
            ctx.addLast("ssl", new SslDuplex(sslConfig));
        };

        //
        try (NetManager neta = new NetManager()) {
            neta.subscribeEvent(payload -> {
                return payload.getEvent().getEventType() == SslHandshakeEvent.class;
            }, SubscribeMode.SYNC, payload -> {
                SslHandshakeEvent handshake = (SslHandshakeEvent) payload.getEvent().getData();
                if (handshake.isComplete()) {
                    System.out.println("cipher = " + handshake.context().getCipherSuite());
                }
            });

            var listener = neta.bind(address, initializer, soConfig);
            System.out.println(SslExampleSupport.listeningMessage(listener, "UDT", sslConfig));
            System.in.read();
        }
    }

    private static SslConfig createSslConfig() {
        SslConfig sslConfig = new SslConfig();
        sslConfig.setAuthType(SslAuthKeyType.PEM);
        sslConfig.setPemCertChain("ssl/server.crt");
        sslConfig.setPemPrivate("ssl/server.pem");
        sslConfig.setProtocols(new String[] { SslProtocol.TLS_v1_2 });
        sslConfig.setCiphers(new String[] { "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256" });
        return sslConfig;
    }
}
