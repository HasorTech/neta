/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.ssladvanced.certchain.tcp;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLPeerUnverifiedException;
import net.hasor.cobble.JsseUtils;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.channel.transport.tcp.TcpSoConfig;
import net.hasor.neta.codec.ssl.*;

/** TCP 证书链示例客户端，验证服务端证书链是否由受信任的 CA 签发。 */
public class CertificateChainClient {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager()) {
            neta.subscribeEvent(payload -> {
                return payload.getEvent().getEventType() == SslHandshakeEvent.class;
            }, payload -> {
                SslHandshakeEvent handshake = (SslHandshakeEvent) payload.getEvent().getData();
                if (handshake.isComplete()) {
                    printCertificateChain(handshake.context());
                }
            });

            neta.subscribe(PlayLoad::isInbound, message -> {
                if (!message.isSuccess()) {
                    System.err.println(message.getError());
                }
            });

            var channels = new ArrayList<NetChannel>();
            var fullChainAddress = new InetSocketAddress("127.0.0.1", 9103);
            channels.add(connect(neta, fullChainAddress, true));
            channels.add(connect(neta, fullChainAddress, false));

            var leafOnlyAddress = new InetSocketAddress("127.0.0.1", 10103);
            channels.add(connect(neta, leafOnlyAddress, true));

            System.in.read();
            for (NetChannel channel : channels) {
                channel.shutdownOutput().get(5, TimeUnit.SECONDS);
            }
        }
    }

    private static NetChannel connect(NetManager neta, InetSocketAddress address, boolean sendClientCertificate) throws Exception {
        SslConfig sslConfig = createSslConfig(sendClientCertificate);
        TcpSoConfig soConfig = TcpProvider.newConfig();

        //
        ProtoInitializer initializer = ctx -> {
            ctx.addLast("ssl", new SslDuplex(sslConfig));
        };

        System.out.println("Connecting to " + address + (sendClientCertificate ? " with client certificate" : " without client certificate"));
        return neta.connectSync(address, initializer, soConfig);
    }

    private static SslConfig createSslConfig(boolean sendClientCertificate) throws GeneralSecurityException, IOException {
        SslConfig sslConfig = new SslConfig();
        KeyStore trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
        trustStore.load(null, null);
        // 信任库只包含根 CA。对端在握手中提供其叶子证书和中间证书。
        try (InputStream certificate = ResourcesUtils.getResourceAsStream("ssl/certchain/root.crt")) {
            trustStore.setCertificateEntry("root-ca", SslUtils.toX509Certificates(certificate)[0]);
        }
        sslConfig.setTrustManagers(JsseUtils.buildTrustManagerFactory(trustStore, null).getTrustManagers());

        if (sendClientCertificate) {
            sslConfig.setAuthType(SslAuthKeyType.PEM);
            sslConfig.setPemCertChain("ssl/certchain/client-chain.crt");
            sslConfig.setPemPrivate("ssl/certchain/client.pem");
        } else {
            sslConfig.setKeyStore(trustStore);
        }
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
