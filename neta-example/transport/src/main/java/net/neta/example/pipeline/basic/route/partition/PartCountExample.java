/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.pipeline.basic.route.partition;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 在同一条 TCP 连接上发送 A:1、B:2、A:3。冒号前是分区键，后面是消息内容。
 * byInitializer 为每个键创建独立的计数器，三个响应依次是 A count=1、B count=1、A count=2。
 *
 * <pre>{@code
 * TCP -> lines -> text -> partition
 *                         |
 *                         +-- A:1     -> A / count (new)   -> A count=1
 *                         +-- B:2     -> B / count (new)   -> B count=1
 *                         `-- A:3     -> A / count (reuse) -> A count=2
 * }</pre>
 */
public class PartCountExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            NetListen listener = startServer(neta);

            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);

            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
            exchange(peer, replies, "A:1", "A count=1");
            exchange(peer, replies, "B:2", "B count=1");
            exchange(peer, replies, "A:3", "A count=2");
        }
    }

    private static NetListen startServer(NetManager neta) throws IOException {
        ProtoInitializer initializer = ProtoHelper.standard().nextDecoder("lines", new LineBasedFrameHandler(128)).nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8)).nextPartition("partition", (context, kind, data) -> {
            if (data instanceof String line) {
                int separator = line.indexOf(':');
                if (separator > 0) {
                    // A:1 和 A:3 都取冒号前的 A，共用同一个计数器。
                    return PartitionKey.newKey(line.substring(0, separator));
                }
            }
            // 没有分区键的消息继续走父管线。
            return null;
        }, partitions -> {
            // 框架为每个新分区调用一次初始化器，各分区的 Counter 独立计数。
            partitions.byInitializer(branch -> branch.addLastDecoder("count", new Counter()));
        }).build();

        return neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer, TcpProvider.newConfig());
    }

    private static void exchange(Socket peer, BufferedReader replies, String message, String expected) throws IOException {
        peer.getOutputStream().write((message + "\n").getBytes(StandardCharsets.UTF_8));
        String reply = replies.readLine();
        if (!StringUtils.equals(expected, reply)) {
            throw new IOException("sent " + message + ", expected " + expected + ", received " + reply);
        }
        System.out.println(message.replace("\n", " + ") + " -> " + reply);
    }

    private static final class Counter implements ProtoHandler<String, String> {
        private int messages;

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<String> source, ProtoSndQueue<String> target) {
            while (source.hasMore()) {
                source.takeMessage();
                context.sendData(PartitionKey.findKey(context) + " count=" + ++this.messages + "\n");
            }
            return ProtoStatus.Next;
        }
    }
}
