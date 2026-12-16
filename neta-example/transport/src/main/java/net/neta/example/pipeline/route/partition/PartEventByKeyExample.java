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
 * 数字只累加，不逐笔回复。父管线收到 sum A 时只向 A 查询小计，查询不会创建新组。
 *
 * <pre>{@code
 * TCP -> lines -> text -> partition -> query
 *
 * A:1    -> add
 * B:2    -> add
 * A:3    -> add
 * sum A  -> fireEvent -> A=4
 * sum B  -> fireEvent -> B=2
 * sum C  -> parent    -> C not found
 * }</pre>
 */
public class PartEventByKeyExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());

            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);

            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
            exchange(peer, replies, "A:1\nB:2\nA:3\nsum A", "A=4");
            exchange(peer, replies, "sum B", "B=2");
            exchange(peer, replies, "sum C", "C not found");
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> {
            var pt = new ProtoPartitionDuplex<String, String>((context, kind, data) -> {
                // 取冒号前的键。A:1 和 A:3 进入同一个 A 分区。
                if (data instanceof String line && line.indexOf(':') > 0) {
                    return PartitionKey.newKey(StringUtils.substringBefore(line, ":"));
                } else {
                    // sum 命令留给父管线，查询时不创建分区。
                    return null;
                }
            });
            pt.configDuplexer(null, b -> {
                b.addLastDecoder("sum", new Sum());
            }, null);

            ProtoPartitionControl control = pt.getControl();
            ProtoHelper.standard()//
                    .nextDecoder("lines", new LineBasedFrameHandler(128))//
                    .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                    .nextDuplex("partition", pt)//
                    .nextDecoder("query", (context, source, target) -> {
                        while (source.hasMore()) {
                            String command = source.takeMessage();
                            if (!StringUtils.startsWith(command, "sum ")) {
                                continue;
                            }

                            PartitionKey key = PartitionKey.newKey(command.substring("sum ".length()));
                            if (control.contains(key)) {
                                var query = SoEventObject.of(context.getChannel(), String.class, "sum");
                                control.fireEvent(key, query, true);
                            } else {
                                context.sendData(key + " not found\n");
                            }
                        }
                        return ProtoStatus.Next;
                    }).config(pip);
        };
    }

    private static final class Sum implements ProtoHandler<String, String> {
        private int total;

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<String> source, ProtoSndQueue<String> target) {
            while (source.hasMore()) {
                String value = StringUtils.substringAfter(source.takeMessage(), ":");
                this.total += Integer.parseInt(value);
            }
            return ProtoStatus.Next;
        }

        @Override
        public boolean onEvent(ProtoContext context, SoEvent event) {
            if (event.getData() instanceof String command && StringUtils.equals("sum", command)) {
                context.sendData(PartitionKey.findKey(context) + "=" + this.total + "\n");
            }
            return true;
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
