/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.timeout.custom;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.timer.Timeout;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoHelper;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 收到请求头 A 后启动计时。正文 B 及时到达，取消本次请求的超时任务。
 *
 * <pre>{@code
 * A -> schedule -> ready -> B -> cancel -> ok
 * }</pre>
 */
public class CancelTimeoutExample {
    public static void main(String[] args) throws Exception {
        try (NetManager server = new NetManager(); Socket client = new Socket()) {
            var listen = server.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());
            client.connect(listen.getLocalAddr(), 3000);
            client.setSoTimeout(3000);
            var replies = new BufferedReader(new InputStreamReader(client.getInputStream(), StandardCharsets.UTF_8));

            client.getOutputStream().write('A');
            System.out.println("收到 " + replies.readLine());
            client.getOutputStream().write('B');
            System.out.println("收到 " + replies.readLine());
        }
    }

    private static ProtoInitializer initializer() {
        return ProtoHelper.standard()//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .nextDecoder("request", (context, source, target) -> {
                    while (source.hasMore()) {
                        String part = source.takeMessage();
                        if (StringUtils.equals("A", part)) {
                            var timer = context.schedule(() -> context.sendData("timeout\n"), 500, TimeUnit.MILLISECONDS);
                            context.context(Timeout.class, timer);
                            context.sendData("ready\n");
                        } else if (StringUtils.equals("B", part)) {
                            Timeout timer = context.context(Timeout.class);
                            if (timer != null && timer.cancel()) {
                                System.out.println("正文到达，超时任务已取消");
                                context.sendData("ok\n");
                            }
                        }
                    }
                    return ProtoStatus.Next;
                }).build();
    }
}
