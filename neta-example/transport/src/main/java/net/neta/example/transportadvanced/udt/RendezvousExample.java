/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.transportadvanced.udt;
import java.io.IOException;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.udt.UdtProvider;
import net.hasor.neta.channel.transport.udt.UdtSoConfig;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 两个对端提前约定各自的本地端口，同时主动连接对方。此模式不需要监听器。
 *
 * <pre>{@code
 * A:port1 -- connectAsync --> B:port2
 * A:port1 <-- connectAsync -- B:port2
 * A       ---- ping --------> B
 * A       <--- pong --------- B
 * }</pre>
 */
public class RendezvousExample {
    public static void main(String[] args) throws Exception {
        UdtSoConfig left = UdtProvider.newConfig();
        UdtSoConfig right = UdtProvider.newConfig();
        choosePorts(left, right);

        try (NetManager a = new NetManager(); NetManager b = new NetManager()) {
            // 两边都先发起连接。若先等待 A，B 就没有机会启动。
            var first = a.connectAsync(right.getRendezvousAddress(), initializer(), left);
            var second = b.connectAsync(left.getRendezvousAddress(), initializer(), right);
            NetChannel channelA = first.get(10, TimeUnit.SECONDS);
            NetChannel channelB = second.get(10, TimeUnit.SECONDS);
            System.out.println("A " + channelA.getLocalAddr() + " -> " + channelA.getRemoteAddr());
            System.out.println("B " + channelB.getLocalAddr() + " -> " + channelB.getRemoteAddr());

            var inbox = new LinkedBlockingQueue<String>();
            channelA.subscribe(PlayLoad::isInbound, payload -> inbox.offer((String) payload.getData()));
            channelB.subscribe(PlayLoad::isInbound, payload -> inbox.offer((String) payload.getData()));
            channelA.sendData("ping\n").get(5, TimeUnit.SECONDS);
            expect("ping", inbox.poll(5, TimeUnit.SECONDS));
            channelB.sendData("pong\n").get(5, TimeUnit.SECONDS);
            expect("pong", inbox.poll(5, TimeUnit.SECONDS));
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> pip.nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8));
    }

    private static void choosePorts(UdtSoConfig left, UdtSoConfig right) throws IOException {
        var local = new InetSocketAddress("127.0.0.1", 0);
        try (DatagramSocket a = new DatagramSocket(local); DatagramSocket b = new DatagramSocket(local)) {
            left.setRendezvousAddress((InetSocketAddress) a.getLocalSocketAddress());
            right.setRendezvousAddress((InetSocketAddress) b.getLocalSocketAddress());
        }
    }

    private static void expect(String expected, String actual) throws IOException {
        System.out.println("[接收] " + actual);
        if (!StringUtils.equals(expected, actual)) {
            throw new IOException("expected " + expected + ", received " + actual);
        }
    }
}
