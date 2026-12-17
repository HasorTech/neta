/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.ssladvanced.tlsversion.udp;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.udp.UdpProvider;
import net.hasor.neta.channel.transport.udp.UdpSoConfig;
import net.hasor.neta.codec.ssl.*;

/** UDP DTLS 1.2 和 1.3 客户端，DTLS 1.3 使用 wolfJSSE。 */
public class ProtocolVersionClient {
    public static void main(String[] args) throws Exception {
        WolfJsse.register();

        try (NetManager neta = new NetManager()) {
            neta.subscribeEvent(payload -> {
                return payload.getEvent().getData() instanceof SslHandshakeEvent handshake && handshake.isComplete();
            }, SubscribeMode.SYNC, payload -> {
                SslHandshakeEvent handshake = (SslHandshakeEvent) payload.getEvent().getData();
                var ssl = handshake.context();
                System.out.println("Negotiated DTLS version = " + ssl.getProtocol() + ", endpoint = " + ssl.getChannel().getRemoteAddr());
            });

            connect(neta, 9212, SslProtocol.DTLS_v1_2, "ssl/ca.crt");
            connect(neta, 10212, SslProtocol.DTLS_v1_3, "ssl/dtls13/ca.crt");

            System.in.read();
        }
    }

    private static void connect(NetManager neta, int port, String version, String certificatePath) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", port);
        SslConfig sslConfig = createSslConfig(version, certificatePath);
        UdpSoConfig soConfig = UdpProvider.newConfig();
        soConfig.setRcvPacketSize(65535);

        ProtoInitializer initializer = ctx -> {
            ctx.addLast("ssl", new SslDuplex(sslConfig));
        };

        System.out.println("connecting to " + address + ", configured DTLS version = " + version);
        neta.connectSync(address, initializer, soConfig);
    }

    private static SslConfig createSslConfig(String version, String certificatePath) throws GeneralSecurityException, IOException {
        SslConfig sslConfig = new SslConfig();

        KeyStore trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
        trustStore.load(null, null);
        try (InputStream certificate = ResourcesUtils.getResourceAsStream(certificatePath)) {
            trustStore.setCertificateEntry("demo-ca", SslUtils.toX509Certificates(certificate)[0]);
        }
        sslConfig.setKeyStore(trustStore);

        // Use the same JSSE provider for the DTLS engine and trust manager.
        var provider = SSLContext.getInstance(version).getProvider();
        sslConfig.setTrustManagerFactory(TrustManagerFactory.getInstance("PKIX", provider));
        sslConfig.setProtocols(new String[] { version });
        return sslConfig;
    }
}
