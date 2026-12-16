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
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 把数字翻倍。第一行无法解析，框架会打印预期的异常日志。observe 保留异常，reply 清除格式错误并回复 ERR，第二行仍可处理。
 *
 * <pre>{@code
 * bad -> parse.onMessage -> observe.onError   -> reply.onError   -> ERR
 * 21  -> parse.onMessage -> observe.onMessage -> reply.onMessage -> 42
 * }</pre>
 */
public class ErrorHandlingExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket listener = new ServerSocket()) {
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            listener.setSoTimeout(5000);

            neta.connectSync(listener.getLocalSocketAddress(), initializer(), TcpProvider.newConfig());
            try (Socket peer = listener.accept()) {
                peer.setSoTimeout(5000);
                var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));

                peer.getOutputStream().write("bad\n".getBytes(StandardCharsets.UTF_8));
                expect(replies, "ERR");

                peer.getOutputStream().write("21\n".getBytes(StandardCharsets.UTF_8));
                expect(replies, "42");
            }
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> ProtoHelper.standard()//
                .nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .<Integer>nextDecoder("parse", (context, source, target) -> {
                    while (source.hasMore() && target.hasSlot()) {
                        String line = source.takeMessage();
                        System.out.println("[parse.onMessage] " + line);
                        target.offerMessage(Integer.parseInt(line));
                    }
                    return ProtoStatus.Next;
                }).nextDecoder("observe", new Observer())//
                .nextDecoder("reply", new Reply())//
                .config(pip);
    }

    private static final class Observer implements ProtoHandler<Integer, Integer> {
        @Override
        public ProtoStatus onError(ProtoContext context, Throwable error, ProtoExceptionHolder holder) {
            // 只记录异常，未调用 clear，下一节点仍会收到同一个错误。
            System.out.println("[observe.onError] " + error);
            return ProtoStatus.Next;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> source, ProtoSndQueue<Integer> target) {
            while (source.hasMore() && target.hasSlot()) {
                Integer value = source.takeMessage();
                System.out.println("[observe.onMessage] " + value);
                target.offerMessage(value);
            }
            return ProtoStatus.Next;
        }
    }

    private static final class Reply implements ProtoHandler<Integer, String> {
        @Override
        public ProtoStatus onError(ProtoContext context, Throwable error, ProtoExceptionHolder holder) {
            if (error instanceof NumberFormatException) {
                // 只处理约定的格式错误，其他异常继续向后传播。
                holder.clear();
                System.out.println("[reply.onError] 清除 " + error.getClass().getSimpleName());
                context.sendData("ERR\n");
            }
            return ProtoStatus.Next;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> source, ProtoSndQueue<String> target) {
            while (source.hasMore()) {
                int value = source.takeMessage();
                System.out.println("[reply.onMessage] " + value + " x 2");
                context.sendData(value * 2 + "\n");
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