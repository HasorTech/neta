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
import net.hasor.neta.channel.routing.ProtoPartitionControl;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * END 结算当前组并申请回收。A 下一笔从零开始，B 继续累加。
 *
 * <pre>{@code
 * TCP -> lines -> text -> partition
 *
 * A:1    -> A=1
 * B:2    -> B=2
 * A:3    -> A=4
 * A:END  -> final A=4 -> close A
 * B:3    -> B=5
 * A:5    -> A=5
 * }</pre>
 */
public class PartCloseAndRecreateExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());

            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);

            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
            exchange(peer, replies, "A:1", "A=1");
            exchange(peer, replies, "B:2", "B=2");
            exchange(peer, replies, "A:3", "A=4");
            exchange(peer, replies, "A:END", "final A=4");
            exchange(peer, replies, "B:3", "B=5");
            exchange(peer, replies, "A:5", "A=5");
        }
    }

    private static ProtoInitializer initializer() {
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
                    pt.byInitializer(b -> {
                        b.addLastDecoder("sum", new Sum(pt.control()));
                    });
                }).config(pip);
    }

    private static final class Sum implements ProtoHandler<String, String> {
        private final ProtoPartitionControl control;
        private       int                   total;

        private Sum(ProtoPartitionControl control) {
            this.control = control;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<String> source, ProtoSndQueue<String> target) {
            PartitionKey key = PartitionKey.findKey(context);
            while (source.hasMore()) {
                String value = StringUtils.substringAfter(source.takeMessage(), ":");
                if (StringUtils.equals("END", value)) {
                    context.sendData("final " + key + "=" + this.total + "\n");
                    // 当前分区的回调结束、队列排空后才回收，其他组继续累加。
                    this.control.requestClose(key);
                } else {
                    this.total += Integer.parseInt(value);
                    context.sendData(key + "=" + this.total + "\n");
                }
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
