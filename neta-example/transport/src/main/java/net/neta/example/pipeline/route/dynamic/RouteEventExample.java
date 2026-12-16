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
import net.hasor.neta.channel.routing.ProtoRouteEvent;
import net.hasor.neta.channel.routing.ProtoRoutingControl;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 首次进入分支触发 onActive。切回已经激活过的分支时，目标分支收到 ProtoRouteEvent。
 *
 * <pre>{@code
 * TCP -> lines -> text -> route
 *
 * hello -> A.onActive -> A active
 * USE B -> B.onActive -> B active
 * USE A -> A.onEvent  -> "B -> A"
 * }</pre>
 */
public class RouteEventExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());

            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);

            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
            exchange(peer, replies, "hello", "A active");
            exchange(peer, replies, "USE B", "B active");
            exchange(peer, replies, "USE A", "B -> A");
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> ProtoHelper.standard()//
                .nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .nextRouteAsStatic("route", "A", r -> {
                    ProtoRoutingControl control = r.control();
                    r.branch("A", b -> {
                        b.nextDecoder("watch", new Watch(control));
                    }).branch("B", b -> {
                        b.nextDecoder("watch", new Watch(control));
                    });
                }).config(pip);
    }

    private static final class Watch implements ProtoHandler<String, String> {
        private final ProtoRoutingControl control;
        private       String              change;

        private Watch(ProtoRoutingControl control) {
            this.control = control;
        }

        @Override
        public void onActive(ProtoContext context) {
            this.change = this.control.current() + " active";
        }

        @Override
        public boolean onEvent(ProtoContext context, SoEvent event) {
            if (event.getData() instanceof ProtoRouteEvent route) {
                this.change = route.fromRoute() + " -> " + route.toRoute();
            }
            return true;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<String> source, ProtoSndQueue<String> target) {
            if (source.hasMore()) {
                String line = source.takeMessage();
                if (StringUtils.startsWith(line, "USE ")) {
                    this.control.switchRoute(StringUtils.substringAfter(line, " "));
                    return ProtoStatus.Stop;
                }
            }
            // 切换生效后，目标分支有一次空输入回调，可以直接回复刚观察到的变化。
            if (this.change != null) {
                context.sendData(this.change + "\n");
                this.change = null;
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
