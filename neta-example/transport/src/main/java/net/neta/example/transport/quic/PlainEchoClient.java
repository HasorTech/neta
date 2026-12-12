/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.transport.quic;
import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicProvider;
import net.hasor.neta.channel.transport.quic.QuicSoConfig;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.string.StringDuplex;

/** Neta 私有明文 QUIC 客户端。 */
public class PlainEchoClient {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 9501);
        QuicSoConfig soConfig = QuicProvider.newConfig();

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
}
