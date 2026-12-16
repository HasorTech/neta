/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.timeout.read;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.string.StringEncoder;

/**
 * 对端连接后保持静默。通道订阅读超时异常，收到后向对端发送 idle。
 *
 * <pre>{@code
 * peer    -> connect -> silence (500 ms)
 * channel -> accept  -> setReadTimeout -> timeout -> idle -> peer
 * }</pre>
 */
public class ReadTimeoutExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); //
             Socket peer = new Socket()) {

            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), textEncoder(), TcpProvider.newConfig());
            listener.onAccept(accepted -> {
                NetChannel channel = (NetChannel) accepted;
                channel.subscribe(message -> {
                    return message.getError() instanceof SoReadTimeoutException;
                }, message -> {
                    System.out.println("[读超时] " + message.getError());
                    channel.sendData("idle\n");
                });
                channel.setReadTimeout(500, TimeUnit.MILLISECONDS);
            });

            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);
            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
            String reply = replies.readLine();
            System.out.println("[对端] 收到 " + reply);
            if (!StringUtils.equals("idle", reply)) {
                throw new IOException("expected idle, received " + reply);
            }
        }
    }

    private static ProtoInitializer textEncoder() {
        return ProtoHelper.standard().nextEncoder("text", new StringEncoder(StandardCharsets.UTF_8)).build();
    }
}