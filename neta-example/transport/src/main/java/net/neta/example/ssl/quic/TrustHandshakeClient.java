/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.ssl.quic;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicProvider;
import net.hasor.neta.channel.transport.quic.QuicSoConfig;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslUtils;

/** QUIC 客户端，完成连接握手后退出。 */
public class TrustHandshakeClient {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 9507);
        QuicSoConfig soConfig = QuicProvider.newConfig();
        soConfig.setSslConfig(createSslConfig());

        //
        ProtoInitializer initializer = ctx -> {
        };

        //
        try (NetManager neta = new NetManager()) {
            QuicChannel connection = (QuicChannel) neta.connectSync(address, initializer, soConfig);
            System.out.println("handshake complete: " + connection.getSslContext().getProtocol());
        }
    }

    private static SslConfig createSslConfig() throws GeneralSecurityException, IOException {
        SslConfig sslConfig = new SslConfig();
        KeyStore trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
        trustStore.load(null, null);
        try (InputStream certificate = ResourcesUtils.getResourceAsStream("ssl/ca.crt")) {
            trustStore.setCertificateEntry("demo-ca", SslUtils.toX509Certificates(certificate)[0]);
        }
        sslConfig.setKeyStore(trustStore);
        sslConfig.setAppProtocol(new String[] { "neta-echo" });
        return sslConfig;
    }
}
