/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.ssladvanced.certchain.udt;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import javax.net.ssl.SSLPeerUnverifiedException;
import net.hasor.cobble.JsseUtils;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.udt.UdtProvider;
import net.hasor.neta.channel.transport.udt.UdtSoConfig;
import net.hasor.neta.codec.UdtMessageByteBufDuplex;
import net.hasor.neta.codec.ssl.*;
import net.neta.example.ssl.SslExampleSupport;

/** UDT 证书链示例服务端，可选择是否发送中间证书。 */
public class CertificateChainServer {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager()) {
            neta.subscribeEvent(payload -> {
                return payload.getEvent().getEventType() == SslHandshakeEvent.class;
            }, SubscribeMode.SYNC, payload -> {
                SslHandshakeEvent handshake = (SslHandshakeEvent) payload.getEvent().getData();
                if (handshake.isComplete()) {
                    printCertificateChain(handshake.context());
                }
            });

            bind(neta, 9418, false);
            bind(neta, 10418, true);

            System.in.read();
        }
    }

    private static void bind(NetManager neta, int port, boolean leafOnly) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", port);
        SslConfig sslConfig = createSslConfig(leafOnly);
        UdtSoConfig soConfig = UdtProvider.newConfig();
        soConfig.setMessageMode(true);

        //
        ProtoInitializer initializer = ctx -> {
            ctx.addLast(new UdtMessageByteBufDuplex());
            ctx.addLast("ssl", new SslDuplex(sslConfig));
        };

        var listener = neta.bind(address, initializer, soConfig);
        String mode = leafOnly ? "leaf-only (leaf certificate only)" : "full (leaf + intermediate CA)";
        System.out.println(SslExampleSupport.listeningMessage(listener, "UDT", sslConfig) + ", certificate chain = " + mode);
    }

    private static SslConfig createSslConfig(boolean leafOnly) throws GeneralSecurityException, IOException {
        SslConfig sslConfig = new SslConfig();
        sslConfig.setAuthType(SslAuthKeyType.PEM);
        sslConfig.setPemCertChain(leafOnly ? "ssl/certchain/server.crt" : "ssl/certchain/server-chain.crt");
        sslConfig.setPemPrivate("ssl/certchain/server.pem");
        sslConfig.setClientAuth(SslClientAuth.OPTIONAL);

        KeyStore trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
        trustStore.load(null, null);
        // 信任库只包含根 CA。对端在握手中提供其叶子证书和中间证书。
        try (InputStream certificate = ResourcesUtils.getResourceAsStream("ssl/certchain/root.crt")) {
            trustStore.setCertificateEntry("root-ca", SslUtils.toX509Certificates(certificate)[0]);
        }
        sslConfig.setTrustManagers(JsseUtils.buildTrustManagerFactory(trustStore, null).getTrustManagers());
        return sslConfig;
    }

    private static void printCertificateChain(SslContext ssl) {
        try {
            Certificate[] chain = ssl.getPeerCertificates();
            StringBuilder output = new StringBuilder("Certificate chain verified");
            output.append(" on ").append(ssl.getChannel().getLocalAddr()).append(" <-> ").append(ssl.getChannel().getRemoteAddr());
            for (int i = 0; i < chain.length; i++) {
                X509Certificate certificate = (X509Certificate) chain[i];
                output.append('\n').append(i + 1).append(". Subject = ").append(certificate.getSubjectX500Principal().getName());
                output.append("\n   Issuer  = ").append(certificate.getIssuerX500Principal().getName());
            }
            System.out.println(output);
        } catch (SSLPeerUnverifiedException e) {
            System.out.println("Peer certificate = none");
        }
    }
}
