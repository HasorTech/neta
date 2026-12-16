/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.transportadvanced.udp;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.transport.udp.UdpProvider;
import net.hasor.neta.channel.transport.udp.UdpSoConfig;

/**
 * 接收区只能装下四个字节。第一包多出的 EF 不会留到下一次接收。
 *
 * <pre>{@code
 * ABCDEF -> buffer(4) -> ABCD
 * XY     -> buffer(4) -> XY
 * }</pre>
 */
public class DatagramSizeExample {
    public static void main(String[] args) throws Exception {
        try (NetManager server = new NetManager(); DatagramSocket peer = new DatagramSocket()) {
            UdpSoConfig config = UdpProvider.newConfig();
            config.setRcvPacketSize(4);
            var inbox = new LinkedBlockingQueue<String>();
            server.subscribe(PlayLoad::isInbound, payload -> {
                ByteBuf data = (ByteBuf) payload.getData();
                try {
                    inbox.offer(data.readString(data.readableBytes(), StandardCharsets.US_ASCII));
                } finally {
                    data.release();
                }
            });
            NetListen listener = server.bind(new InetSocketAddress("127.0.0.1", 0), pip -> {
            }, config);

            for (String text : List.of("ABCDEF", "XY")) {
                byte[] bytes = text.getBytes(StandardCharsets.US_ASCII);
                peer.send(new DatagramPacket(bytes, bytes.length, listener.getLocalAddr()));
                String received = inbox.poll(5, TimeUnit.SECONDS);
                System.out.println(text + " -> " + received);
                if (!StringUtils.equals(text.substring(0, Math.min(4, text.length())), received)) {
                    throw new IOException("数据报内容不符");
                }
            }
        }
    }
}
