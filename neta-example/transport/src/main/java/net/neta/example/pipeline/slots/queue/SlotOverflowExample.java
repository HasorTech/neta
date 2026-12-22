/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.pipeline.slots.queue;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoFullException;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.string.StringEncoder;

/**
 * 管线入口只能接收两条消息。sendData 一次提交三条时，发送任务以 ProtoFullException 失败，调用方拆批重试。
 *
 * <pre>{@code
 * [A, B, C] -> text[2] -> ProtoFullException
 * [A, B]    -> text[2] -> TCP
 * [C]       -> text[2] -> TCP
 * }</pre>
 */
public class SlotOverflowExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket listener = new ServerSocket()) {
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            listener.setSoTimeout(5000);

            var config = TcpProvider.newConfig();
            config.setSndSlotSize(2);
            NetChannel channel = neta.connectSync(listener.getLocalSocketAddress(), initializer(), config);
            try (Socket peer = listener.accept()) {
                peer.setSoTimeout(5000);

                var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
                String[] batch = { "A\n", "B\n", "C\n" };

                // 整批超过入口容量，提交时立即返回失败结果。
                var sent = channel.sendData(batch);
                if (!(sent.getCause() instanceof ProtoFullException)) {
                    throw new IOException("expected ProtoFullException", sent.getCause());
                }
                System.out.println("提交 [A, B, C] 失败，" + sent.getCause().getClass().getSimpleName());

                // 入口没有接收这批消息，仍由调用方拆分并重试。
                String[] first = Arrays.copyOfRange(batch, 0, 2);
                channel.sendData(first).get(5, TimeUnit.SECONDS);
                System.out.println("[重试] 已发送 " + first.length + " 条");
                expect(replies, "A");
                expect(replies, "B");

                channel.sendData(batch[2]).get(5, TimeUnit.SECONDS);
                System.out.println("[重试] 已发送剩余一条");
                expect(replies, "C");
            }
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> pip.nextEncoder("text", new StringEncoder(StandardCharsets.UTF_8));
    }

    private static void expect(BufferedReader replies, String expected) throws IOException {
        String reply = replies.readLine();
        if (!StringUtils.equals(expected, reply)) {
            throw new IOException("expected " + expected + ", received " + reply);
        }
        System.out.println("[对端] 收到 " + reply);
    }
}
