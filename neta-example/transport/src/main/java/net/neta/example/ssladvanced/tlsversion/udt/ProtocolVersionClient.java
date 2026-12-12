/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.ssladvanced.tlsversion.udt;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.udt.UdtProvider;
import net.hasor.neta.channel.transport.udt.UdtSoConfig;
import net.hasor.neta.codec.UdtMessageByteBufDuplex;
import net.hasor.neta.codec.ssl.*;

/** UDT TLS 版本客户端。 */
public class ProtocolVersionClient {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager()) {
            neta.subscribeEvent(payload -> {
                return payload.getEvent().getEventType() == SslHandshakeEvent.class;
            }, SubscribeMode.SYNC, payload -> {
                SslHandshakeEvent handshake = (SslHandshakeEvent) payload.getEvent().getData();
                if (handshake.isComplete()) {
                    var ssl = handshake.context();
                    System.out.println("Negotiated TLS version = " + ssl.getProtocol() + ", endpoint = " + ssl.getChannel().getRemoteAddr());
                }
            });

            connect(neta, 9412, SslProtocol.TLS_v1_3);
            connect(neta, 10412, SslProtocol.TLS_v1_2);

            System.in.read();
        }
    }

    private static void connect(NetManager neta, int port, String version) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", port);
        SslConfig sslConfig = createSslConfig(version);
        UdtSoConfig soConfig = UdtProvider.newConfig();
        soConfig.setMessageMode(true);

        //
        ProtoInitializer initializer = ctx -> {
            ctx.addLast(new UdtMessageByteBufDuplex());
            ctx.addLast("ssl", new SslDuplex(sslConfig));
        };

        System.out.println("connecting to " + address + ", configured TLS version = " + version);
        neta.connectSync(address, initializer, soConfig);
    }

    private static SslConfig createSslConfig(String version) throws GeneralSecurityException, IOException {
        SslConfig sslConfig = new SslConfig();

        KeyStore trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
        trustStore.load(null, null);
        try (InputStream certificate = ResourcesUtils.getResourceAsStream("ssl/ca.crt")) {
            trustStore.setCertificateEntry("demo-ca", SslUtils.toX509Certificates(certificate)[0]);
        }
        sslConfig.setKeyStore(trustStore);
        sslConfig.setProtocols(new String[] { version });
        return sslConfig;
    }
}
