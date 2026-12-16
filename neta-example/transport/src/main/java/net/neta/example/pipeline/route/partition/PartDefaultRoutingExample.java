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
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 标明键的数字按组累加，单独输入的数字记入默认组。help 由父管线回答。
 *
 * <pre>{@code
 * TCP -> lines -> text -> partition -> help
 *
 * A:1  -> A       -> A=1
 * 2    -> default -> default=2
 * A:3  -> A       -> A=4
 * 4    -> default -> default=6
 * help -> parent  -> usage
 * }</pre>
 */
public class PartDefaultRoutingExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());

            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);

            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
            exchange(peer, replies, "A:1", "A=1");
            exchange(peer, replies, "2", "default=2");
            exchange(peer, replies, "A:3", "A=4");
            exchange(peer, replies, "4", "default=6");
            exchange(peer, replies, "help", "send a keyed or plain number");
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
                    } else if (data instanceof String line && StringUtils.isNumeric(line)) {
                        // 无键数字进入默认组，help 继续走父管线。
                        return PartitionKey.defaultKey();
                    } else {
                        return null;
                    }
                }, pt -> {
                    pt.byInitializer(b -> {
                        String group = PartitionKey.findKey(b).getKey();
                        b.addLastDecoder("sum", new Sum(group));
                    }).byDefault(b -> {
                        b.addLastDecoder("sum", new Sum("default"));
                    });
                }).nextDecoder("help", (context, source, target) -> {
                    while (source.hasMore()) {
                        if (StringUtils.equals("help", source.takeMessage())) {
                            context.sendData("send a keyed or plain number\n");
                        }
                    }
                    return ProtoStatus.Next;
                }).config(pip);
    }

    private static final class Sum implements ProtoHandler<String, String> {
        private final String group;
        private       int    total;

        private Sum(String group) {
            this.group = group;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<String> source, ProtoSndQueue<String> target) {
            while (source.hasMore()) {
                String line = source.takeMessage();
                String value = line.contains(":") ? StringUtils.substringAfter(line, ":") : line;
                this.total += Integer.parseInt(value);
                context.sendData(this.group + "=" + this.total + "\n");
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
