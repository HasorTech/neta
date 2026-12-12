/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.ssladvanced.portunification.udp;
import java.net.InetSocketAddress;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.routing.ProtoRoutingDataSelector;
import net.hasor.neta.channel.transport.udp.UdpProvider;
import net.hasor.neta.channel.transport.udp.UdpSoConfig;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import net.hasor.neta.codec.ssl.SslProtocol;
import net.hasor.neta.codec.string.StringDuplex;
import net.neta.example.ssl.SslExampleSupport;

/** 在同一个 UDP 端口接收明文和 DTLS 回显请求。 */
public class SharedPortServer {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 9217);
        SslConfig sslConfig = createSslConfig();
        UdpSoConfig soConfig = UdpProvider.newConfig();
        soConfig.setRcvPacketSize(65535);

        //
        ProtoInitializer initializer = ctx -> {
            ProtoRoutingDataSelector<ByteBuf, ByteBuf> selector = (context, src, dst) -> {
                ByteBuf data = src.peekMessage();
                if (data == null || data.readableBytes() == 0) {
                    return null;
                }

                // 示例客户端发送 DTLS ClientHello，或以 ASCII 文本开头的明文回显请求。
                return data.getByte(data.readerIndex()) == 0x16 ? "tls" : "plain";
            };

            ProtoRoutingDuplex<ByteBuf, ByteBuf> router = new ProtoRoutingDuplex<>(selector);
            router.addBranch("tls", branch -> {
                branch.addLast("ssl", new SslDuplex(sslConfig));
                branch.addLastDecoder("line", new LineBasedFrameHandler(4096));
                branch.addLast("string", new StringDuplex());
            });
            router.addBranch("plain", branch -> {
                branch.addLastDecoder("line", new LineBasedFrameHandler(4096));
                branch.addLast("string", new StringDuplex());
            });
            ctx.addLast("route", router);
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
            System.out.println(SslExampleSupport.listeningMessage(listener, "UDP", sslConfig));
            System.in.read();
        }
    }

    private static SslConfig createSslConfig() {
        SslConfig sslConfig = new SslConfig();
        sslConfig.setProtocols(new String[] { SslProtocol.DTLS_v1_2 });
        sslConfig.setAuthType(SslAuthKeyType.PEM);
        sslConfig.setPemCertChain("ssl/server.crt");
        sslConfig.setPemPrivate("ssl/server.pem");
        return sslConfig;
    }
}
