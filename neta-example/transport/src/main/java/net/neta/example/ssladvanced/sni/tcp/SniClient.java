/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.ssladvanced.sni.tcp;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLPeerUnverifiedException;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.channel.transport.tcp.TcpSoConfig;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import net.hasor.neta.codec.ssl.SslHandshakeEvent;
import net.hasor.neta.codec.ssl.SslUtils;

/** TCP SNI 客户端。 */
public class SniClient {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 9113);
        String[] serverNames = { "api.example.test", "www.example.test" };

        //
        try (NetManager neta = new NetManager()) {
            neta.subscribeEvent(payload -> {
                return payload.getEvent().getEventType() == SslHandshakeEvent.class;
            }, payload -> {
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

            var channels = new ArrayList<NetChannel>();
            for (String serverName : serverNames) {
                SslConfig sslConfig = createSslConfig(serverName);
                TcpSoConfig soConfig = TcpProvider.newConfig();

                //
                ProtoInitializer initializer = ctx -> {
                    // TCP 字节流直接交给 SslDuplex，由它处理 TLS 握手和加解密。
                    ctx.addLast("ssl", new SslDuplex(sslConfig));
                };

                channels.add(neta.connectSync(address, initializer, soConfig));
            }

            System.in.read();
            for (NetChannel channel : channels) {
                channel.shutdownOutput().get(5, TimeUnit.SECONDS);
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
        return sslConfig;
    }
}
