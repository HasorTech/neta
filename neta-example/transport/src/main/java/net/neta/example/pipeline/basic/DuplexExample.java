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
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDecoder;
import net.hasor.neta.codec.string.StringEncoder;

/**
 * 在一个双工器中按方向调用解码器和编码器。两条路径共用 text 节点。
 *
 * <pre>{@code
 * RCV  TCP -> lines -> text (ByteBuf -> String) -> reply
 * SND  TCP <---------- text (ByteBuf <- String) <- reply
 * }</pre>
 */
public class DuplexExample {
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
        return pip -> ProtoHelper.standard()//
                .nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", textCodec())//
                .nextDecoder("reply", (context, source, target) -> {
                    while (source.hasMore()) {
                        String reply = "echo:" + source.takeMessage();
                        System.out.println("[reply] 回复 " + reply);
                        context.sendData(reply + "\n");
                    }
                    return ProtoStatus.Next;
                }).config(pip);
    }

    private static ProtoDuplex<ByteBuf, String, String, ByteBuf> textCodec() {
        var decoder = new StringDecoder(StandardCharsets.UTF_8);
        var encoder = new StringEncoder(StandardCharsets.UTF_8);
        return (context, receive, rcvUp, rcvDown, sndUp, sndDown) -> {
            if (receive) {
                if (rcvUp.hasMore()) {
                    System.out.println("[入站 text] ByteBuf -> String");
                }
                return decoder.onMessage(context, rcvUp, rcvDown);
            } else {
                if (sndUp.hasMore()) {
                    System.out.println("[出站 text] String -> ByteBuf");
                }
                return encoder.onMessage(context, sndUp, sndDown);
            }
        };
    }

    private static void expect(BufferedReader replies, String expected) throws IOException {
        String reply = replies.readLine();
        if (!StringUtils.equals(expected, reply)) {
            throw new IOException("expected " + expected + ", received " + reply);
        }
        System.out.println("[对端] 收到 " + reply);
    }
}
