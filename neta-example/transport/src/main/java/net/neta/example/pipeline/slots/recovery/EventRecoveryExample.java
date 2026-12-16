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
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 对端只发送一次 A。本地处理器还没就绪，先回复 waiting，把 A 留在队列里。
 * 应用调用 fireEvent 发布 ready，处理器再次进入 onMessage，取出原来的 A 并回显。
 *
 * <pre>{@code
 * TCP: A           -> onMessage -> keep [A] -> Stop
 * fireEvent(ready) -> onEvent   -> ready = true
 *                  -> onMessage -> take A   -> echo A
 * }</pre>
 */
public class EventRecoveryExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket listener = new ServerSocket()) {
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            listener.setSoTimeout(5000);

            NetChannel channel = neta.connectSync(listener.getLocalSocketAddress(), initializer(), TcpProvider.newConfig());
            try (Socket peer = listener.accept()) {
                peer.setSoTimeout(5000);

                var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
                System.out.println("[对端] 只发送一次 A");
                peer.getOutputStream().write("A\n".getBytes(StandardCharsets.UTF_8));
                expect(replies, "waiting");

                // 从应用线程发布本地事件，无需对端再写一行。
                System.out.println("[本地应用] 发布 ready 事件");
                channel.fireEvent(String.class, "ready");
                expect(replies, "A");
            }
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> ProtoHelper.standard()//
                .nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .nextDecoder("gate", new Gate())//
                .config(pip);
    }

    private static final class Gate implements ProtoHandler<String, String> {
        private boolean ready;

        @Override
        public boolean onEvent(ProtoContext context, SoEvent event) {
            if (event.getData() instanceof String signal && StringUtils.equals("ready", signal)) {
                this.ready = true;
                System.out.println("[gate.onEvent] 收到 " + signal + "，允许消费");
            }
            return true;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<String> source, ProtoSndQueue<String> target) {
            if (!this.ready && source.hasMore()) {
                // 不调用 takeMessage，恢复时仍能读到这条消息。
                System.out.println("[gate.onMessage] 暂停，保留 " + source.peekMessage(-1));
                context.sendData("waiting\n");
                return ProtoStatus.Stop;
            }
            while (source.hasMore()) {
                String item = source.takeMessage();
                System.out.println("[gate.onMessage] 恢复，取出 " + item + "，队列剩余 " + source.peekMessage(-1));
                context.sendData(item + "\n");
            }
            return ProtoStatus.Next;
        }
    }

    private static void expect(BufferedReader replies, String expected) throws IOException {
        String reply = replies.readLine();
        if (!StringUtils.equals(expected, reply)) {
            throw new IOException("expected " + expected + ", received " + reply);
        }
        System.out.println("[对端] 收到 " + reply);
    }
}
