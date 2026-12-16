/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.transportadvanced.sctp;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import com.sun.nio.sctp.ShutdownNotification;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.sctp.SctpMessage;
import net.hasor.neta.channel.transport.sctp.SctpNotificationEvent;
import net.hasor.neta.channel.transport.sctp.SctpProvider;
import net.hasor.neta.codec.SctpMessageByteBufDuplex;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 建立关联后发送一条普通消息，再由客户端关闭。服务端分别订阅协议通知和业务消息。
 *
 * <pre>{@code
 * connect -> SCTP notification -> subscribeEvent
 * ping    -> text              -> subscribe
 * close   -> SCTP notification -> subscribeEvent
 * }</pre>
 */
public class NotificationExample {
    public static void main(String[] args) throws Exception {
        try (NetManager server = new NetManager(); NetManager client = new NetManager()) {
            var events = new LinkedBlockingQueue<String>();
            server.subscribeEvent(PlayLoad::isEvent, SubscribeMode.SYNC, payload -> {
                if (payload.getEvent().getData() instanceof SctpNotificationEvent event) {
                    var notification = event.getNotification();
                    System.out.println("[通知] " + notification);
                    if (notification instanceof ShutdownNotification) {
                        events.offer("shutdown");
                    }
                }
            });
            server.subscribe(PlayLoad::isInbound, payload -> {
                System.out.println("[消息] " + payload.getData());
                events.offer((String) payload.getData());
            });

            NetListen listener = startServer(server);
            NetChannel channel = client.connectSync(listener.getLocalAddr(), initializer(), SctpProvider.newConfig());
            channel.sendData("ping").get(5, TimeUnit.SECONDS);
            expect("ping", events.poll(5, TimeUnit.SECONDS));

            channel.close().get(5, TimeUnit.SECONDS);
            expect("shutdown", events.poll(5, TimeUnit.SECONDS));
        }
    }

    private static NetListen startServer(NetManager server) throws IOException {
        return server.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), SctpProvider.newConfig());
    }

    public static ProtoInitializer initializer() {
        return pip -> ProtoHelper.typed(SctpMessage.class, SctpMessage.class)//
                .nextDuplex("payload", new SctpMessageByteBufDuplex())//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .config(pip);
    }

    private static void expect(String expected, String actual) throws IOException {
        System.out.println("[接收] " + actual);
        if (!StringUtils.equals(expected, actual)) {
            throw new IOException("expected " + expected + ", received " + actual);
        }
    }
}
