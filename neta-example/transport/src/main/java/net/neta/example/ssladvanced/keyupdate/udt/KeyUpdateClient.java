/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.ssladvanced.keyupdate.udt;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.udt.UdtProvider;
import net.hasor.neta.channel.transport.udt.UdtSoConfig;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.UdtMessageByteBufDuplex;
import net.hasor.neta.codec.ssl.*;
import net.hasor.neta.codec.string.StringDuplex;

/** UDT 客户端在同一连接上更新密钥并继续收发。 */
public class KeyUpdateClient {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 9422);
        SslConfig sslConfig = createSslConfig();
        UdtSoConfig soConfig = UdtProvider.newConfig();
        soConfig.setMessageMode(true);

        //
        ProtoInitializer initializer = ctx -> {
            ctx.addLast(new UdtMessageByteBufDuplex());
            ctx.addLast("ssl", new SslDuplex(sslConfig));
            ctx.addLastDecoder("line", new LineBasedFrameHandler(4096));
            ctx.addLast("string", new StringDuplex());
        };

        //
        try (NetManager neta = new NetManager()) {
            neta.subscribe(PlayLoad::isInbound, message -> {
                if (!message.isSuccess()) {
                    System.err.println(message.getError());
                } else if (message.getData() instanceof String line) {
                    System.out.println("reply = " + line);
                    if (StringUtils.equals("echo:before", line)) {
                        try {
                            NetChannel channel = (NetChannel) message.getSource();
                            channel.findProtoContext(SslContext.class).updateKeys();
                            System.out.println("TLS key update requested on connection " + channel.getChannelId());
                            channel.sendData("after\n");
                        } catch (IOException failure) {
                            throw new UncheckedIOException(failure);
                        }
                    }
                }
            });

            NetChannel channel = neta.connectSync(address, initializer, soConfig);
            channel.sendData("before\n").get(10, TimeUnit.SECONDS);
            System.in.read();
        }
    }

    private static SslConfig createSslConfig() throws GeneralSecurityException, IOException {
        SslConfig sslConfig = new SslConfig();
        sslConfig.setProtocols(new String[] { SslProtocol.TLS_v1_3 });
        sslConfig.setProvider(SslProvider.OPEN_SSL);
        KeyStore trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
        trustStore.load(null, null);
        try (InputStream certificate = ResourcesUtils.getResourceAsStream("ssl/ca.crt")) {
            trustStore.setCertificateEntry("demo-ca", SslUtils.toX509Certificates(certificate)[0]);
        }
        sslConfig.setKeyStore(trustStore);
        return sslConfig;
    }
}
