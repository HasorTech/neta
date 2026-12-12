/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.ssladvanced.keyupdate.tcp;
import java.net.InetSocketAddress;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.channel.transport.tcp.TcpSoConfig;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.ssl.*;
import net.hasor.neta.codec.string.StringDuplex;
import net.neta.example.ssl.SslExampleSupport;

/** TCP 密钥更新回显服务端。 */
public class KeyUpdateServer {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 9122);
        SslConfig sslConfig = createSslConfig();
        TcpSoConfig soConfig = TcpProvider.newConfig();

        //
        ProtoInitializer initializer = ctx -> {
            ctx.addLast("ssl", new SslDuplex(sslConfig));
            ctx.addLastDecoder("line", new LineBasedFrameHandler(4096));
            ctx.addLast("string", new StringDuplex());
        };

        //
        try (NetManager neta = new NetManager()) {
            neta.subscribe(PlayLoad::isInbound, message -> {
                if (message.getData() instanceof String line) {
                    NetChannel channel = (NetChannel) message.getSource();
                    channel.sendData("echo:" + line + "\n");
                }
            });

            var listener = neta.bind(address, initializer, soConfig);
            System.out.println(SslExampleSupport.listeningMessage(listener, "TCP", sslConfig));
            System.in.read();
        }
    }

    private static SslConfig createSslConfig() {
        SslConfig sslConfig = new SslConfig();
        sslConfig.setProtocols(new String[] { SslProtocol.TLS_v1_3 });
        sslConfig.setProvider(SslProvider.JSSE);
        sslConfig.setAuthType(SslAuthKeyType.PEM);
        sslConfig.setPemCertChain("ssl/server.crt");
        sslConfig.setPemPrivate("ssl/server.pem");
        return sslConfig;
    }
}
