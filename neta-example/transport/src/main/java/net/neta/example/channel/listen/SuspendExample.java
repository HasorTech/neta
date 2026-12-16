/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.channel.listen;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 暂停接入时 A 仍可通信，新来的 B 会被关闭。恢复监听后 C 可以接入。
 *
 * <pre>{@code
 * A -> echo -> suspend -> echo -> resume
 *              B -------> close
 *                                 C ----> echo
 * }</pre>
 */
public class SuspendExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), textLines(), TcpProvider.newConfig());
            neta.subscribe(PlayLoad::isInbound, message -> {
                NetChannel channel = (NetChannel) message.getSource();
                channel.sendData(message.getData() + "\n");
            });

            try (Socket a = connect(listener)) {
                var replies = reader(a);
                exchange(a, replies, "A1", "A1");
                listener.suspend();
                exchange(a, replies, "A2", "A2");

                // TCP 握手可能已完成，读到 EOF 或连接重置才能确认 B 被关闭。
                try (Socket b = connect(listener)) {
                    int result = b.getInputStream().read();
                    System.out.println("B read=" + result);
                    if (result != -1) {
                        throw new IOException("unexpected input from B");
                    }
                } catch (SocketException closed) {
                    System.out.println("B " + closed.getMessage());
                }

                listener.resume();
                try (Socket c = connect(listener)) {
                    exchange(c, reader(c), "C", "C");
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

    private static Socket connect(NetListen listener) throws IOException {
        Socket peer = new Socket("127.0.0.1", listener.getListenPort());
        peer.setSoTimeout(5000);
        return peer;
    }

    private static BufferedReader reader(Socket peer) throws IOException {
        return new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
    }

    private static void exchange(Socket peer, BufferedReader replies, String message, String expected) throws IOException {
        peer.getOutputStream().write((message + "\n").getBytes(StandardCharsets.UTF_8));
        String reply = replies.readLine();
        System.out.println(message + " -> " + reply);
        if (!StringUtils.equals(expected, reply)) {
            throw new IOException("expected " + expected + ", received " + reply);
        }
    }
}
