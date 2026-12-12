/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.ssladvanced.sni.quic;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.X509Certificate;
import javax.net.ssl.SSLPeerUnverifiedException;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.quic.QuicProvider;
import net.hasor.neta.channel.transport.quic.QuicSoConfig;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslHandshakeEvent;
import net.hasor.neta.codec.ssl.SslUtils;

/** QUIC SNI 客户端。 */
public class SniClient {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 9513);
        String[] serverNames = { "api.example.test", "www.example.test" };

        //
        try (NetManager neta = new NetManager()) {
            neta.subscribeEvent(payload -> {
                return payload.getEvent().getEventType() == SslHandshakeEvent.class;
            }, SubscribeMode.SYNC, payload -> {
                SslHandshakeEvent handshake = (SslHandshakeEvent) payload.getEvent().getData();
                if (handshake.isComplete()) {
                    var ssl = handshake.context();
                    try {
                        X509Certificate peer = (X509Certificate) ssl.getPeerCertificates()[0];
                        System.out.println("SNI sent = " + ssl.getSniHostName() + ", peer certificate = " + peer.getSubjectX500Principal().getName());
                    } catch (SSLPeerUnverifiedException e) {
                        System.err.println(e);
                    }
                }
            });

            for (String serverName : serverNames) {
                QuicSoConfig soConfig = QuicProvider.newConfig();
                // QUIC 在连接层完成 TLS 1.3 握手，SSL 配置直接交给 QUIC。
                soConfig.setSslConfig(createSslConfig(serverName));

                //
                ProtoInitializer initializer = ctx -> {
                };

                neta.connectSync(address, initializer, soConfig);
            }
        }
    }

    private static SslConfig createSslConfig(String serverName) throws GeneralSecurityException, IOException {
        SslConfig sslConfig = new SslConfig();
        KeyStore trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
        trustStore.load(null, null);
        try (InputStream certificate = ResourcesUtils.getResourceAsStream("ssl/san/ca.crt")) {
            trustStore.setCertificateEntry("demo-ca", SslUtils.toX509Certificates(certificate)[0]);
        }
        sslConfig.setKeyStore(trustStore);
        // 将本次请求的域名写入 ClientHello 的 SNI，连接的实际地址仍是 127.0.0.1。
        sslConfig.setSniHostName(serverName);
        // QUIC 仍会校验服务端证书。这里明确指定与本次虚拟主机对应的身份。
        sslConfig.setPeerHost(serverName);
        sslConfig.setAppProtocol(new String[] { "neta-echo" });
        return sslConfig;
    }
}
