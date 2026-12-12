/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.ssladvanced.san.udt;
import java.net.InetSocketAddress;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.udt.UdtProvider;
import net.hasor.neta.channel.transport.udt.UdtSoConfig;
import net.hasor.neta.codec.UdtMessageByteBufDuplex;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import net.neta.example.ssl.SslExampleSupport;

/** UDT SAN 主机名校验服务端。 */
public class SanServer {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 9411);
        SslConfig sslConfig = createSslConfig();
        UdtSoConfig soConfig = UdtProvider.newConfig();
        soConfig.setMessageMode(true);

        //
        ProtoInitializer initializer = ctx -> {
            // UDT 使用消息模式，消息先转换为字节缓冲，再由 SslDuplex 处理 TLS。
            ctx.addLast(new UdtMessageByteBufDuplex());
            ctx.addLast("ssl", new SslDuplex(sslConfig));
        };

        //
        try (NetManager neta = new NetManager()) {
            var listener = neta.bind(address, initializer, soConfig);
            System.out.println(SslExampleSupport.listeningMessage(listener, "UDT", sslConfig));
            System.in.read();
        }
    }

    private static SslConfig createSslConfig() {
        SslConfig sslConfig = new SslConfig();
        // 两次连接使用同一张服务端证书。它的 SAN 包含 localhost。
        sslConfig.setAuthType(SslAuthKeyType.PEM);
        sslConfig.setPemCertChain("ssl/server.crt");
        sslConfig.setPemPrivate("ssl/server.pem");
        return sslConfig;
    }
}
