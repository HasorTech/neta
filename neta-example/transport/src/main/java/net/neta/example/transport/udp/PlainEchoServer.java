/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.transport.udp;
import java.net.InetSocketAddress;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.udp.UdpProvider;
import net.hasor.neta.channel.transport.udp.UdpSoConfig;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/** UDP 明文回显服务端。 */
public class PlainEchoServer {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 9201);
        UdpSoConfig soConfig = UdpProvider.newConfig();
        soConfig.setRcvPacketSize(1500);

        //
        ProtoInitializer initializer = ctx -> {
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

            NetListen listener = neta.bind(address, initializer, soConfig);
            System.out.println("listening on " + listener.getLocalAddr());
            System.in.read();
        }
    }
}
