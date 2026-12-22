/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.ssladvanced.portunification.tcp;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.util.ArrayList;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.channel.transport.tcp.TcpSoConfig;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import net.hasor.neta.codec.ssl.SslUtils;
import net.hasor.neta.codec.string.StringDuplex;

/** 显式选择明文或 TLS，连接同一个回显端口。 */
public class SharedPortClient {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 9117);

        //
        try (NetManager neta = new NetManager()) {
            neta.subscribe(PlayLoad::isInbound, message -> {
                if (!message.isSuccess()) {
                    System.err.println(message.getError());
                } else if (message.getData() instanceof String line) {
                    System.out.println("reply = " + line);
                }
            });

            var channels = new ArrayList<NetChannel>();
            for (boolean tls : new boolean[] { true, false }) {
                SslConfig sslConfig = tls ? createSslConfig() : null;
                TcpSoConfig soConfig = TcpProvider.newConfig();

                //
                ProtoInitializer initializer = ctx -> {
                    if (tls) {
                        ctx.addLast("ssl", new SslDuplex(sslConfig));
                    }
                    ctx.addLastDecoder("line", new LineBasedFrameHandler(4096));
                    ctx.addLast("string", new StringDuplex());
                };

                NetChannel channel = neta.connectSync(address, initializer, soConfig);
                channels.add(channel);
                String request = tls ? "ping (TLS)\n" : "ping (plaintext)\n";
                channel.sendData(request).get(10, TimeUnit.SECONDS);
            }

            System.in.read();
            for (NetChannel channel : channels) {
                channel.shutdownOutput().get(5, TimeUnit.SECONDS);
            }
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
        return sslConfig;
    }
}
