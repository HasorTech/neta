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
 * 先累加，收到 MUL 后把小计交给乘法分支。乘法从这个小计继续计算。
 *
 * <pre>{@code
 * TCP -> lines -> text -> route
 *
 * 2   -> ADD    -> ADD=2
 * 3   -> ADD    -> ADD=5
 * MUL -> seed 5 -> MUL=5
 * 4   -> MUL    -> MUL=20
 * 5   -> MUL    -> MUL=100
 * }</pre>
 */
public class RouteSwitchSeedExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());

            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);

            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
            exchange(peer, replies, "2", "ADD=2");
            exchange(peer, replies, "3", "ADD=5");
            exchange(peer, replies, "MUL", "MUL=5");
            exchange(peer, replies, "4", "MUL=20");
            exchange(peer, replies, "5", "MUL=100");
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> ProtoHelper.standard()//
                .nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .nextRouteAsStatic("route", "ADD", r -> {
                    ProtoRoutingControl control = r.control();
                    r.branch("ADD", b -> {
                        b.nextDecoder("add", new Add(control));
                    }).branch("MUL", b -> {
                        b.nextDecoder("multiply", new Multiply(control));
                    });
                }).config(pip);
    }

    private static final class Add implements ProtoHandler<String, String> {
        private final ProtoRoutingControl control;
        private       int                 total;

        private Add(ProtoRoutingControl control) {
            this.control = control;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<String> source, ProtoSndQueue<String> target) {
            while (source.hasMore()) {
                String line = source.takeMessage();
                if (StringUtils.equals("MUL", line)) {
                    this.control.switchRoute("MUL", this.total);
                    return ProtoStatus.Stop;
                }

                this.total += Integer.parseInt(line);
                context.sendData("ADD=" + this.total + "\n");
            }
            return ProtoStatus.Next;
        }
    }

    private static final class Multiply implements ProtoHandler<String, String> {
        private final ProtoRoutingControl control;
        private       int                 total;

        private Multiply(ProtoRoutingControl control) {
            this.control = control;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<String> source, ProtoSndQueue<String> target) {
            // 切换生效后先执行一次空输入回调。取走小计后，后续数字只做乘法。
            if (this.control.takeSeed() instanceof Integer subtotal) {
                this.total = subtotal;
                context.sendData("MUL=" + this.total + "\n");
            }

            while (source.hasMore()) {
                this.total *= Integer.parseInt(source.takeMessage());
                context.sendData("MUL=" + this.total + "\n");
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
