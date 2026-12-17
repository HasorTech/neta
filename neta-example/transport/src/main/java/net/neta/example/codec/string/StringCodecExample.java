/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.codec.string;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDecoder;
import net.hasor.neta.codec.string.StringEncoder;

/**
 * 分开配置两个方向的字符集。客户端用 UTF-8 发出中文，用 GBK 读取回显。
 *
 * <pre>{@code
 * RCV  UTF-8 -> lines -> StringDecoder -> 你好
 * SND  GBK   <---------- StringEncoder <- echo:你好
 * }</pre>
 */
public class StringCodecExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());

            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);

            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), Charset.forName("GBK")));
            peer.getOutputStream().write("你好\n".getBytes(StandardCharsets.UTF_8));
            expect(replies, "echo:你好");
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> pip.nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDecoder("decode", new StringDecoder(StandardCharsets.UTF_8))//
                .nextEncoder("encode", new StringEncoder(Charset.forName("GBK")))//
                .nextDecoder("reply", (context, source, target) -> {
                    while (source.hasMore()) {
                        context.sendData("echo:" + source.takeMessage() + "\n");
                    }
                    return ProtoStatus.Next;
                });
    }

    private static void expect(BufferedReader replies, String expected) throws IOException {
        String reply = replies.readLine();
        if (!StringUtils.equals(expected, reply)) {
            throw new IOException("expected " + expected + ", received " + reply);
        }
        System.out.println(reply);
    }
}
