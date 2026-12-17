/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.pipeline.basic;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;

/**
 * 分别装配两个单向处理器。解码器只处理入站消息，编码器只处理出站消息。
 *
 * <pre>{@code
 * RCV  TCP -> lines -> decode -> reply
 * SND  TCP <---------- encode <- reply
 * }</pre>
 */
public class CodecExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());

            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);

            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
            peer.getOutputStream().write("ping\n".getBytes(StandardCharsets.UTF_8));
            expect(replies, "echo:ping");
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> pip.nextDecoder("lines", new LineBasedFrameHandler(128))//
                .<String>nextDecoder("decode", (context, source, target) -> {
                    while (source.hasMore() && target.hasSlot()) {
                        ByteBuf frame = source.takeMessage();
                        try {
                            String text = frame.readString(frame.readableBytes(), StandardCharsets.UTF_8);
                            System.out.println("[入站 decode] ByteBuf -> String  " + text);
                            target.offerMessage(text);
                        } finally {
                            frame.release();
                        }
                    }
                    return ProtoStatus.Next;
                })//
                .<String>nextEncoder("encode", (context, source, target) -> {
                    while (source.hasMore() && target.hasSlot()) {
                        String text = source.takeMessage();
                        System.out.println("[出站 encode] String -> ByteBuf  " + text.stripTrailing());
                        target.offerMessage(ByteBuf.wrap(text.getBytes(StandardCharsets.UTF_8)));
                    }
                    return ProtoStatus.Next;
                })//
                .nextDecoder("reply", (context, source, target) -> {
                    while (source.hasMore()) {
                        String reply = "echo:" + source.takeMessage();
                        System.out.println("[reply] 回复 " + reply);
                        context.sendData(reply + "\n");
                    }
                    return ProtoStatus.Next;
                });
    }

    private static void expect(BufferedReader replies, String expected) throws IOException {
        String reply = replies.readLine();
        if (!StringUtils.equals(expected, reply)) {
            throw new IOException("expected " + expected + ", received " + reply);
        }
        System.out.println("[对端] 收到 " + reply);
    }
}
