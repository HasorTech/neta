/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.pipeline.slots.recovery;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 两个分区共用父管线 reply 的一个槽位。分区 1 一次交出 A、B，父管线取走 A 后，框架再投递 B。
 * 分区 2 的 C、D 走相同路径。对端只写一次，分区无需手动重试。
 *
 * <pre>{@code
 * 1:A B -> partition 1 -> [A, B] --+
 *                                  +-> reply[1] -> A -> B -> C -> D
 * 2:C D -> partition 2 -> [C, D] --+
 * }</pre>
 */
public class PartitionQueueExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());

            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);

            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
            String input = "1:A B\n2:C D\n";
            System.out.println("[对端] 一次写入 " + input.lines().toList());
            peer.getOutputStream().write(input.getBytes(StandardCharsets.UTF_8));

            for (String expected : new String[] { "A", "B", "C", "D" }) {
                String reply = replies.readLine();
                if (!StringUtils.equals(expected, reply)) {
                    throw new IOException("expected " + expected + ", received " + reply);
                }
                System.out.println("[对端] 收到 " + reply);
            }
        }
    }

    public static ProtoInitializer initializer() {
        var limit = new ProtoConfig();
        limit.setRcvSlotSize(1);

        return pip -> ProtoHelper.standard()//
                .nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .nextPartition("streams", (context, kind, data) -> {
                    // 冒号前是分区键，1:A B 交给分区 1，2:C D 交给分区 2。
                    if (data instanceof String line && line.indexOf(':') > 0) {
                        return PartitionKey.newKey(StringUtils.substringBefore(line, ":"));
                    }
                    return null;
                }, p -> {
                    p.byInitializer(branch -> {
                        branch.addLastDecoder("split", split());//两个分区各自把 AB、CD 拆分
                    });
                }).nextDecoder("reply", limit, (context, source, target) -> {
                    // 这里只消费父管线的消息。空位释放后，框架会继续转交分区剩余的输出。
                    while (source.hasMore()) {
                        int before = source.getCapacity() - source.queueSize();
                        String item = source.takeMessage();
                        int after = source.getCapacity() - source.queueSize();
                        System.out.printf("[父管线 reply] 取出 %s，空位 %d -> %d%n", item, before, after);
                        context.sendData(item + "\n");
                    }
                    return ProtoStatus.Next;
                }).config(pip);
    }

    private static ProtoHandler<String, String> split() {
        return (context, source, target) -> {
            while (source.hasMore()) {
                String body = StringUtils.substringAfter(source.takeMessage(), ":");
                String[] items = StringUtils.split(body);
                if (!target.offerMessage(items)) {
                    throw new IOException("分区输出队列容量不足");
                }
                System.out.printf("[分区 %s] 一次输出 %s%n", PartitionKey.findKey(context), Arrays.toString(items));
            }
            return ProtoStatus.Next;
        };
    }
}
