/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.pipeline.route.dynamic;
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
import net.hasor.neta.channel.routing.ProtoRoutingControl;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * PREFIX 开启前缀，PLAIN 恢复原样回显。命令回复显示当前分支，下次进入路由时切换。
 *
 * <pre>{@code
 * TCP -> lines -> text -> route
 *
 * hello    -> plain  -> hello
 * PREFIX # -> plain  -> plain ready
 * one      -> prefix -> #one
 * two      -> prefix -> #two
 * PLAIN    -> prefix -> prefix ready
 * three    -> plain  -> three
 * }</pre>
 */
public class RouteNextTickExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());

            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);

            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
            exchange(peer, replies, "hello", "hello");
            exchange(peer, replies, "PREFIX #", "plain ready");
            exchange(peer, replies, "one", "#one");
            exchange(peer, replies, "two", "#two");
            exchange(peer, replies, "PLAIN", "prefix ready");
            exchange(peer, replies, "three", "three");
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> ProtoHelper.standard()//
                .nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .nextRouteAsStatic("route", "plain", r -> {
                    ProtoRoutingControl control = r.control();
                    r.branch("plain", b -> {
                        b.nextDecoder("reply", (context, source, target) -> {
                            while (source.hasMore()) {
                                String line = source.takeMessage();
                                if (StringUtils.startsWith(line, "PREFIX ")) {
                                    // 前缀随切换请求传递。此时仍由 plain 回复。
                                    control.switchRouteNextTick("prefix", StringUtils.substringAfter(line, " "));
                                    context.sendData(control.current() + " ready\n");
                                } else {
                                    context.sendData(line + "\n");
                                }
                            }
                            return ProtoStatus.Next;
                        });
                    }).branch("prefix", b -> {
                        b.nextDecoder("reply", new Prefix(control));
                    });
                }).config(pip);
    }

    private static final class Prefix implements ProtoHandler<String, String> {
        private final ProtoRoutingControl control;
        private       String              prefix;

        private Prefix(ProtoRoutingControl control) {
            this.control = control;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<String> source, ProtoSndQueue<String> target) {
            if (this.control.hasSeed()) {
                this.prefix = (String) this.control.takeSeed();
            }
            while (source.hasMore()) {
                String line = source.takeMessage();
                if (StringUtils.equals("PLAIN", line)) {
                    this.control.switchRouteNextTick("plain");
                    context.sendData(this.control.current() + " ready\n");
                } else {
                    context.sendData(this.prefix + line + "\n");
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
