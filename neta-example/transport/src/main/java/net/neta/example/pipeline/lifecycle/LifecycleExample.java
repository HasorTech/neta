/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.pipeline.lifecycle;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 同一个节点在激活后接收本地事件和两条消息。观察初始化、激活和关闭各调用几次。
 *
 * <pre>{@code
 * onInit -> onActive -> onEvent(ready) -> onMessage(A) -> onMessage(B) -> onClose
 * }</pre>
 */
public class LifecycleExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket listener = new ServerSocket()) {
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            listener.setSoTimeout(5000);

            NetChannel channel = neta.connectSync(listener.getLocalSocketAddress(), initializer(), TcpProvider.newConfig());
            try (Socket peer = listener.accept()) {
                peer.setSoTimeout(5000);
                var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));

                channel.fireEvent(String.class, "ready");
                peer.getOutputStream().write("A\n".getBytes(StandardCharsets.UTF_8));
                expect(replies, "echo:A");
                peer.getOutputStream().write("B\n".getBytes(StandardCharsets.UTF_8));
                expect(replies, "echo:B");

                peer.shutdownOutput();
                channel.close().get(5, TimeUnit.SECONDS);
            }
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> ProtoHelper.standard()//
                .nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .nextDecoder("echo", new Echo())//
                .config(pip);
    }

    private static final class Echo implements ProtoHandler<String, String> {
        private int count;

        @Override
        public void onInit(String name, int poolSize, ProtoContext context) {
            System.out.println("onInit    节点 " + name);
        }

        @Override
        public void onActive(ProtoContext context) {
            System.out.println("onActive  开始接收");
        }

        @Override
        public boolean onEvent(ProtoContext context, SoEvent event) {
            if (event.getData() instanceof String signal) {
                System.out.println("onEvent   收到本地事件 " + signal);
            }
            return true;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<String> source, ProtoSndQueue<String> target) {
            while (source.hasMore()) {
                String line = source.takeMessage();
                this.count++;
                System.out.println("onMessage 收到 " + line);
                context.sendData("echo:" + line + "\n");
            }
            return ProtoStatus.Next;
        }

        @Override
        public void onClose(ProtoContext context) {
            System.out.println("onClose   共处理 " + this.count + " 条消息");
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
