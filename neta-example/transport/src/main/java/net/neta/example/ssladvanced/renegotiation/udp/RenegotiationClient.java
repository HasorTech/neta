/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.ssladvanced.renegotiation.udp;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import javax.net.ssl.SSLException;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.udp.UdpProvider;
import net.hasor.neta.channel.transport.udp.UdpSoConfig;
import net.hasor.neta.codec.ssl.*;

/** UDP 客户端在建立 DTLS 1.2 连接后主动发起重协商。 */
public class RenegotiationClient {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 9121);
        SslConfig sslConfig = createSslConfig();
        UdpSoConfig soConfig = UdpProvider.newConfig();
        soConfig.setRcvPacketSize(2048);

        //
        ProtoInitializer initializer = ctx -> {
            ctx.addLast("ssl", new SslDuplex(sslConfig));
        };

        //
        try (NetManager neta = new NetManager()) {
            neta.subscribeEvent(payload -> {
                return payload.getEvent().getEventType() == SslHandshakeEvent.class;
            }, SubscribeMode.ASYNC, payload -> {
                SslHandshakeEvent handshake = (SslHandshakeEvent) payload.getEvent().getData();
                System.out.println(handshake);
                if (handshake.isInitial() && handshake.isComplete()) {
                    // The asynchronous callback can start a new handshake outside the pipeline.
                    try {
                        handshake.context().renegotiate();
                    } catch (SSLException failure) {
                        throw new UncheckedIOException(failure);
                    }
                }
            });

            neta.connectSync(address, initializer, soConfig);
            System.in.read();
        }
    }

    private static SslConfig createSslConfig() throws GeneralSecurityException, IOException {
        SslConfig sslConfig = new SslConfig();
        sslConfig.setProvider(SslProvider.OPEN_SSL);

        KeyStore trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
        trustStore.load(null, null);
        try (InputStream certificate = ResourcesUtils.getResourceAsStream("ssl/ca.crt")) {
            trustStore.setCertificateEntry("demo-ca", SslUtils.toX509Certificates(certificate)[0]);
        }
        sslConfig.setKeyStore(trustStore);
        sslConfig.setPeerHost("localhost");
        sslConfig.setEndpointAlgorithm("HTTPS");
        sslConfig.setProtocols(new String[] { SslProtocol.DTLS_v1_2 });
        return sslConfig;
    }
}
