/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.channel.manage;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.string.StringEncoder;

/**
 * 服务端根据连接 ID 主动向 B 发通知。最后向两端发送 end，A 只收到 end。
 *
 * <pre>{@code
 * server ---------------------> A [end]
 * server -> findChannel(id B) -> B [notice, end]
 * }</pre>
 */
public class ChannelLookupExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), textEncoder(), TcpProvider.newConfig());
            var accepted = new LinkedBlockingQueue<SoChannel<?>>();
            listener.onAccept(accepted::offer);

            try (Socket a = connect(listener); Socket b = connect(listener)) {
                // 按远端地址识别 B，两个接入回调的顺序不固定。
                SoChannel<?> first = accepted.poll(5, TimeUnit.SECONDS);
                SoChannel<?> second = accepted.poll(5, TimeUnit.SECONDS);
                if (first == null || second == null) {
                    throw new IOException("等待两条连接接入超时");
                }
                long id = first.getRemoteAddr().equals(b.getLocalSocketAddress()) ? first.getChannelId() : second.getChannelId();

                NetChannel target = (NetChannel) neta.findChannel(id);
                System.out.println("推送到 channel " + target.getChannelId());
                target.sendData("notice\n").get(5, TimeUnit.SECONDS);

                for (SoChannel<?> channel : List.of(first, second)) {
                    ((NetChannel) channel).sendData("end\n").get(5, TimeUnit.SECONDS);
                }
                var replies = reader(b);
                expect("A", "end", reader(a).readLine());
                expect("B", "notice", replies.readLine());
                expect("B", "end", replies.readLine());
            }
        }
    }

    private static ProtoInitializer textEncoder() {
        return ProtoHelper.standard().nextEncoder("text", new StringEncoder(StandardCharsets.UTF_8)).build();
    }

    private static Socket connect(NetListen listener) throws IOException {
        Socket peer = new Socket("127.0.0.1", listener.getListenPort());
        peer.setSoTimeout(5000);
        return peer;
    }

    private static BufferedReader reader(Socket peer) throws IOException {
        return new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
    }

    private static void expect(String receiver, String expected, String actual) throws IOException {
        System.out.println("[" + receiver + "] 收到 " + actual);
        if (!StringUtils.equals(expected, actual)) {
            throw new IOException("expected " + expected + ", received " + actual);
        }
    }
}
