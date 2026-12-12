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
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.JsseUtils;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicProvider;
import net.hasor.neta.channel.transport.quic.QuicSoConfig;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslUtils;
import net.hasor.neta.codec.string.StringDuplex;

/** QUIC 双向证书认证客户端。 */
public class ClientCertEchoClient {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 9503);
        QuicSoConfig soConfig = QuicProvider.newConfig();
        soConfig.setSslConfig(createSslConfig());

        //
        ProtoInitializer initializer = ctx -> {
            // 连接负责握手，每条流分别安装应用管线。
            if (ctx.getChannel() instanceof QuicStreamChannel) {
                ctx.addLast(new QuicMessageByteBufDuplex());
                ctx.addLastDecoder("line", new LineBasedFrameHandler(4096));
                ctx.addLast("string", new StringDuplex());
            }
        };

        //
        try (NetManager neta = new NetManager()) {
            QuicChannel connection = (QuicChannel) neta.connectSync(address, initializer, soConfig);
            QuicStreamChannel stream = connection.newBidiStreamSync();
            stream.subscribe(PlayLoad::isInbound, message -> {
                if (!message.isSuccess()) {
                    System.err.println(message.getError());
                } else if (message.getData() instanceof String line) {
                    System.out.println("reply = " + line);
                }
            });

            stream.sendData("ping\n").get(10, TimeUnit.SECONDS);
            System.in.read();
        }
    }

    private static SslConfig createSslConfig() throws GeneralSecurityException, IOException {
        SslConfig sslConfig = new SslConfig();
        sslConfig.setAuthType(SslAuthKeyType.PEM);
        sslConfig.setPemCertChain("ssl/client.crt");
        sslConfig.setPemPrivate("ssl/client.pem");
        KeyStore trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
        trustStore.load(null, null);
        try (InputStream certificate = ResourcesUtils.getResourceAsStream("ssl/ca.crt")) {
            trustStore.setCertificateEntry("demo-ca", SslUtils.toX509Certificates(certificate)[0]);
        }
        sslConfig.setTrustManagers(JsseUtils.buildTrustManagerFactory(trustStore, null).getTrustManagers());
        sslConfig.setAppProtocol(new String[] { "neta-echo" });
        return sslConfig;
    }
}
