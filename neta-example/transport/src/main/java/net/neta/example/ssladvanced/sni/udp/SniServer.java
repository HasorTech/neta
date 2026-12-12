/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.ssladvanced.sni.udp;
import java.net.InetSocketAddress;
import java.security.cert.X509Certificate;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.udp.UdpProvider;
import net.hasor.neta.channel.transport.udp.UdpSoConfig;
import net.hasor.neta.codec.ssl.*;
import net.neta.example.ssl.SslExampleSupport;

/** UDP SNI 服务端。 */
public class SniServer {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 9213);
        SslConfig sslConfig = createSslConfig();
        UdpSoConfig soConfig = UdpProvider.newConfig();
        soConfig.setRcvPacketSize(65535);

        //
        ProtoInitializer initializer = ctx -> {
            ctx.addLast("ssl", new SslDuplex(sslConfig));
        };

        //
        try (NetManager neta = new NetManager()) {
            neta.subscribeEvent(payload -> {
                return payload.getEvent().getEventType() == SslHandshakeEvent.class;
            }, SubscribeMode.SYNC, payload -> {
                SslHandshakeEvent handshake = (SslHandshakeEvent) payload.getEvent().getData();
                if (handshake.isComplete()) {
                    var ssl = handshake.context();
                    X509Certificate local = (X509Certificate) ssl.getLocalCertificates()[0];
                    System.out.println("SNI received = " + ssl.getSniHostName() + ", selected certificate = " + local.getSubjectX500Principal().getName());
                }
            });

            var listener = neta.bind(address, initializer, soConfig);
            System.out.println(SslExampleSupport.listeningMessage(listener, "UDP", sslConfig));
            System.in.read();
        }
    }

    private static SslConfig createSslConfig() {
        SslConfig sslConfig = new SslConfig();
        // 密钥库中的两张证书分别对应 api.example.test 和 www.example.test，服务端按收到的 SNI 选证。
        sslConfig.setAuthType(SslAuthKeyType.JKS);
        sslConfig.setJksResource("ssl/san/server.p12");
        sslConfig.setKeyPassword("changeit");
        // UDP 使用 DTLS 1.2，SslDuplex 按数据报处理握手和加解密。
        sslConfig.setProtocols(new String[] { SslProtocol.DTLS_v1_2 });
        return sslConfig;
    }
}
