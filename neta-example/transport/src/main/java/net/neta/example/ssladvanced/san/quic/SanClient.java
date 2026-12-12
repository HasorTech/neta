/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.ssladvanced.san.quic;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import javax.net.ssl.SSLPeerUnverifiedException;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.quic.QuicProvider;
import net.hasor.neta.channel.transport.quic.QuicSoConfig;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslHandshakeEvent;
import net.hasor.neta.codec.ssl.SslUtils;

/** QUIC SAN 主机名校验客户端。 */
public class SanClient {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 9511);
        // 只改变客户端要验证的名称。localhost 在证书的 SAN 中，missing.example.test 不在。
        String[] serverNames = { "localhost", "missing.example.test" };

        //
        try (NetManager neta = new NetManager()) {
            neta.subscribeEvent(payload -> {
                return payload.getEvent().getEventType() == SslHandshakeEvent.class;
            }, SubscribeMode.SYNC, payload -> {
                SslHandshakeEvent handshake = (SslHandshakeEvent) payload.getEvent().getData();
                if (handshake.isComplete()) {
                    try {
                        X509Certificate peer = (X509Certificate) handshake.context().getPeerCertificates()[0];
                        System.out.println("Verified name = " + handshake.context().getPeerHost());
                        System.out.println("Peer certificate = " + peer.getSubjectX500Principal().getName());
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

                System.out.println("SNI = localhost, requested identity = " + serverName);
                try {
                    neta.connectSync(address, initializer, soConfig);
                } catch (IOException e) {
                    if (!StringUtils.equals("missing.example.test", serverName) || !(e.getCause() instanceof CertificateException)) {
                        throw e;
                    }
                    System.err.println(e.getCause());
                }
            }
        }
    }

    private static SslConfig createSslConfig(String serverName) throws GeneralSecurityException, IOException {
        SslConfig sslConfig = new SslConfig();

        KeyStore trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
        trustStore.load(null, null);
        try (InputStream certificate = ResourcesUtils.getResourceAsStream("ssl/ca.crt")) {
            trustStore.setCertificateEntry("demo-ca", SslUtils.toX509Certificates(certificate)[0]);
        }
        sslConfig.setKeyStore(trustStore);
        // 两次发送相同的 SNI，只改变用于 SAN 校验的名称。
        sslConfig.setSniHostName("localhost");
        sslConfig.setPeerHost(serverName);
        sslConfig.setAppProtocol(new String[] { "neta-echo" });
        return sslConfig;
    }
}
