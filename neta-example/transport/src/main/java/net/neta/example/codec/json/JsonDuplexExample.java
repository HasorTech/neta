/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.codec.json;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.json.JsonDuplex;
import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * 字符串每 4 个字符分一段，收到一段立即回显。对端读到前半段才继续发送。
 *
 * <pre>{@code
 * ["abcde  -> START_ARRAY, START_STRING, abcd  -> ["abcd
 * fgh"]    -> efgh, END_STRING, END_ARRAY       -> efgh"]
 * }</pre>
 */
public class JsonDuplexExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            var listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());
            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);

            peer.getOutputStream().write("[\"abcde".getBytes(UTF_8));
            expect(peer, "[\"abcd");
            peer.getOutputStream().write("fgh\"]".getBytes(UTF_8));
            expect(peer, "efgh\"]");
        }
    }

    public static ProtoInitializer initializer() {
        return ctx -> ctx.nextDuplex("json", new JsonDuplex(4))//
                .nextDecoder("reply", (context, source, target) -> {
                    while (source.hasMore()) {
                        var token = source.takeMessage();
                        String value = token.getValue() == null ? "" : " " + token.getValue();
                        System.out.println(token.getPath() + " " + token.getType() + value);
                        context.sendData(token);
                    }
                    return ProtoStatus.Next;
                });
    }

    private static void expect(Socket peer, String expected) throws IOException {
        byte[] reply = peer.getInputStream().readNBytes(expected.length());
        if (!StringUtils.equals(expected, new String(reply, UTF_8))) {
            throw new IOException("回显分段错误");
        }
    }
}
