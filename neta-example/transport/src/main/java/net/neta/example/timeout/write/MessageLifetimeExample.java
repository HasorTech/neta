/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.timeout.write;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.udt.UdtMessage;
import net.hasor.neta.channel.transport.udt.UdtProvider;
import net.hasor.neta.channel.transport.udt.UdtSoConfig;
import net.hasor.neta.codec.UdtMessageByteBufDecoder;
import net.hasor.neta.codec.string.StringDecoder;

/**
 * 消息有效期从创建时开始。第一条在提交前已过期，第二条不设期限，继续使用原连接。
 *
 * <pre>{@code
 * old -> TTL 50 ms -> wait 100 ms -> SoWriteTimeoutException
 * new -> TTL -1    ----------------> peer
 * }</pre>
 */
public class MessageLifetimeExample {
    public static void main(String[] args) throws Exception {
        try (NetManager server = new NetManager(); //
             NetManager client = new NetManager()) {

            UdtSoConfig config = UdtProvider.newConfig();
            config.setMessageMode(true);
            var inbox = new LinkedBlockingQueue<String>();
            server.subscribe(PlayLoad::isInbound, payload -> {
                inbox.offer((String) payload.getData());
            });
            NetListen listener = server.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), config);
            NetChannel channel = client.connectSync(listener.getLocalAddr(), initializer(), config);

            UdtMessage expired = message("old", 50);
            Thread.sleep(100);
            try {
                channel.sendData(expired).get(5, TimeUnit.SECONDS);
                throw new IOException("过期消息不应发送成功");
            } catch (ExecutionException error) {
                if (!(error.getCause() instanceof SoWriteTimeoutException)) {
                    throw error;
                }
                System.out.println("[发送] " + error.getCause());
            }

            channel.sendData(message("new", -1)).get(5, TimeUnit.SECONDS);
            expect("new", inbox.poll(5, TimeUnit.SECONDS));
        }
    }

    public static ProtoInitializer initializer() {
        // 只在入站转换正文，出站保留调用方设置的 TTL。
        return pip -> ProtoHelper.typed(UdtMessage.class, UdtMessage.class)//
                .nextDecoder("payload", new UdtMessageByteBufDecoder())//
                .nextDecoder("text", new StringDecoder(StandardCharsets.UTF_8))//
                .config(pip);
    }

    private static UdtMessage message(String text, int ttl) {
        return UdtMessage.of(ByteBuf.wrap(text.getBytes(StandardCharsets.UTF_8)), true, ttl);
    }

    private static void expect(String expected, String actual) throws IOException {
        System.out.println("[接收] " + actual);
        if (!StringUtils.equals(expected, actual)) {
            throw new IOException("expected " + expected + ", received " + actual);
        }
    }
}