/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.codec.string;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.FixedLengthFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 同一句“你好”使用不同字符集收发。比较服务端实际回显的字节数和十六进制值。
 *
 * <pre>{@code
 * UTF-8    -> E4 BD A0 E5 A5 BD -> 你好
 * GBK      -> C4 E3 BA C3       -> 你好
 * UTF-16BE -> 4F 60 59 7D       -> 你好
 * }</pre>
 */
public class StringCharsetExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager()) {
            exchange(neta, StandardCharsets.UTF_8, "E4 BD A0 E5 A5 BD");
            exchange(neta, Charset.forName("GBK"), "C4 E3 BA C3");
            exchange(neta, StandardCharsets.UTF_16BE, "4F 60 59 7D");
        }
    }

    private static void exchange(NetManager neta, Charset charset, String expected) throws IOException {
        byte[] request = "你好".getBytes(charset);
        try (Socket peer = new Socket()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(charset, request.length), TcpProvider.newConfig());

            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);

            peer.getOutputStream().write(request);
            byte[] reply = peer.getInputStream().readNBytes(request.length);
            String hex = HexFormat.ofDelimiter(" ").withUpperCase().formatHex(reply);
            if (!StringUtils.equals(expected, hex)) {
                throw new IOException("expected " + expected + ", received " + hex);
            }
            System.out.printf("%s -> %s (%d bytes)%n", charset, hex, reply.length);
        }
    }

    public static ProtoInitializer initializer(Charset charset, int length) {
        // 先按字节数收齐本例的两个汉字，避免在多字节字符中间解码。
        return pip -> pip.nextDecoder("frame", new FixedLengthFrameHandler(length))//
                .nextDuplex("text", new StringDuplex(charset))//
                .nextDecoder("reply", (context, source, target) -> {
                    while (source.hasMore()) {
                        String text = source.takeMessage();
                        if (!StringUtils.equals("你好", text)) {
                            throw new IOException("unexpected decoded text: " + text);
                        }
                        context.sendData(text);
                    }
                    return ProtoStatus.Next;
                });
    }
}
