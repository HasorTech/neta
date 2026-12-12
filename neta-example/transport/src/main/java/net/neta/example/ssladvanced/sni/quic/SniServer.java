/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.ssladvanced.sni.quic;
import java.net.InetSocketAddress;
import java.security.cert.X509Certificate;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.quic.QuicProvider;
import net.hasor.neta.channel.transport.quic.QuicSoConfig;
import net.hasor.neta.channel.transport.quic.QuicTicketPolicy;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslHandshakeEvent;

/** QUIC SNI 服务端。 */
public class SniServer {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 9513);
        QuicSoConfig soConfig = QuicProvider.newConfig();
        // QUIC 在连接层完成 TLS 1.3 握手，SSL 配置直接交给 QUIC。
        soConfig.setSslConfig(createSslConfig());
        soConfig.setTicketPolicy(QuicTicketPolicy.REJECT);

        //
        ProtoInitializer initializer = ctx -> {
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
            System.out.println("listening on " + listener.getLocalAddr());
            System.in.read();
        }
    }

    private static SslConfig createSslConfig() {
        SslConfig sslConfig = new SslConfig();
        // 密钥库中的两张证书分别对应 api.example.test 和 www.example.test，服务端按收到的 SNI 选证。
        sslConfig.setAuthType(SslAuthKeyType.JKS);
        sslConfig.setJksResource("ssl/san/server.p12");
        sslConfig.setKeyPassword("changeit");
        sslConfig.setAppProtocol(new String[] { "neta-echo" });
        return sslConfig;
    }
}
