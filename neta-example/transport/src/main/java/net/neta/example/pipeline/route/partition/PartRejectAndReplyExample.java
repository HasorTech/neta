/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.pipeline.route.partition;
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
import net.hasor.neta.channel.routing.ProtoPartitionPolicy.ReceivePolicy;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 只允许 A 和 B。收到未知组时，先回复错误，再关闭连接。
 *
 * <pre>{@code
 * TCP -> lines -> text -> partition -> error
 *
 * A:1  -> Accept -> A=1
 * B:2  -> Accept -> B=2
 * C:9  -> Reject -> ERR -> close TCP
 * }</pre>
 */
public class PartRejectAndReplyExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());

            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);

            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
            exchange(peer, replies, "A:1", "A=1");
            exchange(peer, replies, "B:2", "B=2");
            exchange(peer, replies, "C:9", "ERR unknown group");
            if (replies.readLine() != null) {
                throw new IOException("expected EOF after rejection");
            }
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> ProtoHelper.standard()//
                .nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .nextPartition("partition", (context, kind, data) -> {
                    // 取冒号前的键。A:1 和 A:3 进入同一个 A 分区。
                    if (data instanceof String line && line.indexOf(':') > 0) {
                        return PartitionKey.newKey(StringUtils.substringBefore(line, ":"));
                    } else {
                        return null;
                    }
                }, pt -> {
                    // 只在创建新分区时检查组名。
                    pt.policy((context, control, key, kind, data) -> {
                        if (StringUtils.equals("A", key.getKey()) || StringUtils.equals("B", key.getKey())) {
                            return ReceivePolicy.Accept;
                        } else {
                            return ReceivePolicy.Reject;
                        }
                    }).byInitializer(b -> {
                        b.addLastDecoder("sum", new Sum());
                    });
                }).nextDecoder("error", new RejectFeedback())//
                .config(pip);
    }

    private static final class Sum implements ProtoHandler<String, String> {
        private int total;

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<String> source, ProtoSndQueue<String> target) {
            PartitionKey key = PartitionKey.findKey(context);
            while (source.hasMore()) {
                String value = StringUtils.substringAfter(source.takeMessage(), ":");
                this.total += Integer.parseInt(value);
                context.sendData(key + "=" + this.total + "\n");
            }
            return ProtoStatus.Next;
        }
    }

    private static final class RejectFeedback implements ProtoHandler<String, String> {
        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<String> source, ProtoSndQueue<String> target) {
            return target.offerMessage(source) ? ProtoStatus.Next : ProtoStatus.Stop;
        }

        @Override
        public ProtoStatus onError(ProtoContext context, Throwable error, ProtoExceptionHolder holder) {
            if (error instanceof IllegalStateException && StringUtils.equals("rejected the trigger by policy.", error.getMessage())) {
                // 只处理本示例预期的策略拒绝。错误响应交给出站管线后，再让连接有序关闭。
                holder.clear();
                context.sendData("ERR unknown group\n").onCompleted(sent -> context.getChannel().close());
                return ProtoStatus.Stop;
            }
            return ProtoStatus.Next;
        }
    }

    private static void exchange(Socket peer, BufferedReader replies, String message, String expected) throws IOException {
        peer.getOutputStream().write((message + "\n").getBytes(StandardCharsets.UTF_8));
        String reply = replies.readLine();
        if (!StringUtils.equals(expected, reply)) {
            throw new IOException("sent " + message + ", expected " + expected + ", received " + reply);
        }
        System.out.println(message.replace("\n", ", ") + " -> " + reply);
    }
}
