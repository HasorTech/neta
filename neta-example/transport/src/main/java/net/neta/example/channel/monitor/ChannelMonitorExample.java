/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.channel.monitor;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 两次收发都包含换行，查看底层字节计数和最近活动时间。
 *
 * <pre>{@code
 * A\n   -> 2 bytes -> A\n
 * BBB\n -> 4 bytes -> BBB\n
 * }</pre>
 */
public class ChannelMonitorExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket server = startServer()) {
            NetChannel channel = neta.connectSync(server.getLocalSocketAddress(), textLines(), TcpProvider.newConfig());
            try (Socket peer = server.accept()) {
                peer.setSoTimeout(5000);
                var replies = reader(peer);
                var inbox = new LinkedBlockingQueue<String>();
                channel.subscribe(PlayLoad::isInbound, payload -> inbox.offer((String) payload.getData()));

                NetMonitor monitor = channel.getMonitor();
                for (String text : List.of("A", "BBB")) {
                    long sent = monitor.getSndCounterBytes();
                    long received = monitor.getRcvCounterBytes();
                    channel.sendData(text + "\n").get(5, TimeUnit.SECONDS);
                    String request = replies.readLine();
                    peer.getOutputStream().write((request + "\n").getBytes(StandardCharsets.UTF_8));
                    expect(text, inbox.poll(5, TimeUnit.SECONDS));
                    System.out.printf("发送 +%d  接收 +%d  最后活动=%d%n", monitor.getSndCounterBytes() - sent, monitor.getRcvCounterBytes() - received, monitor.getLastActiveTime());
                }
            }
        }
    }

    private static ProtoInitializer textLines() {
        return ProtoHelper.standard()//
                .nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .build();
    }

    private static BufferedReader reader(Socket peer) throws IOException {
        return new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
    }

    private static void expect(String expected, String actual) throws IOException {
        System.out.println("[接收] " + actual);
        if (!StringUtils.equals(expected, actual)) {
            throw new IOException("expected " + expected + ", received " + actual);
        }
    }

    private static ServerSocket startServer() throws IOException {
        ServerSocket server = new ServerSocket(0, 2, InetAddress.getByName("127.0.0.1"));
        server.setSoTimeout(5000);
        return server;
    }
}
