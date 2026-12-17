/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.ssladvanced.tlsversion.udp;
import java.net.InetSocketAddress;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.udp.UdpProvider;
import net.hasor.neta.channel.transport.udp.UdpSoConfig;
import net.hasor.neta.codec.ssl.*;
import net.neta.example.ssl.SslExampleSupport;

/** UDP DTLS 1.2 和 1.3 服务端，DTLS 1.3 使用 wolfJSSE。 */
public class ProtocolVersionServer {
    public static void main(String[] args) throws Exception {
        WolfJsse.register();

        try (NetManager neta = new NetManager()) {
            neta.subscribeEvent(payload -> {
                return payload.getEvent().getData() instanceof SslHandshakeEvent handshake && handshake.isComplete();
            }, SubscribeMode.SYNC, payload -> {
                SslHandshakeEvent handshake = (SslHandshakeEvent) payload.getEvent().getData();
                var ssl = handshake.context();
                System.out.println("Negotiated DTLS version = " + ssl.getProtocol() + ", endpoint = " + ssl.getChannel().getLocalAddr());
            });

            bind(neta, 9212, SslProtocol.DTLS_v1_2, "ssl/server.crt");
            bind(neta, 10212, SslProtocol.DTLS_v1_3, "ssl/dtls13/server.crt");

            System.in.read();
        }
    }

    private static void bind(NetManager neta, int port, String version, String certificatePath) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", port);
        SslConfig sslConfig = createSslConfig(version, certificatePath);
        UdpSoConfig soConfig = UdpProvider.newConfig();
        soConfig.setRcvPacketSize(65535);

        ProtoInitializer initializer = ctx -> {
            ctx.addLast("ssl", new SslDuplex(sslConfig));
        };

        var listener = neta.bind(address, initializer, soConfig);
        System.out.println(SslExampleSupport.listeningMessage(listener, "UDP", sslConfig) + ", configured DTLS version = " + version);
    }

    private static SslConfig createSslConfig(String version, String certificatePath) {
        SslConfig sslConfig = new SslConfig();
        sslConfig.setAuthType(SslAuthKeyType.PEM);
        sslConfig.setPemCertChain(certificatePath);
        sslConfig.setPemPrivate("ssl/server.pem");
        sslConfig.setProtocols(new String[] { version });
        return sslConfig;
    }
}
