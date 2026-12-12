/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.ssladvanced.cipher.quic;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.quic.QuicProvider;
import net.hasor.neta.channel.transport.quic.QuicSoConfig;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslHandshakeEvent;
import net.hasor.neta.codec.ssl.SslUtils;

/** QUIC 密码套件客户端。 */
public class CipherSuiteClient {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 9514);
        String[] ciphers = { "TLS_AES_128_GCM_SHA256", "TLS_CHACHA20_POLY1305_SHA256" };

        //
        try (NetManager neta = new NetManager()) {
            neta.subscribeEvent(payload -> {
                return payload.getEvent().getEventType() == SslHandshakeEvent.class;
            }, SubscribeMode.SYNC, payload -> {
                SslHandshakeEvent handshake = (SslHandshakeEvent) payload.getEvent().getData();
                if (handshake.isComplete()) {
                    System.out.println("cipher = " + handshake.context().getCipherSuite());
                }
            });

            for (String cipher : ciphers) {
                QuicSoConfig soConfig = QuicProvider.newConfig();
                soConfig.setSslConfig(createSslConfig(cipher));

                //
                ProtoInitializer initializer = ctx -> {
                };

                neta.connectSync(address, initializer, soConfig);
            }
        }
    }

    private static SslConfig createSslConfig(String cipher) throws GeneralSecurityException, IOException {
        SslConfig sslConfig = new SslConfig();

        KeyStore trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
        trustStore.load(null, null);
        try (InputStream certificate = ResourcesUtils.getResourceAsStream("ssl/ca.crt")) {
            trustStore.setCertificateEntry("demo-ca", SslUtils.toX509Certificates(certificate)[0]);
        }
        sslConfig.setKeyStore(trustStore);
        sslConfig.setCiphers(new String[] { cipher });
        sslConfig.setAppProtocol(new String[] { "neta-echo" });
        return sslConfig;
    }
}
