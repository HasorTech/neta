/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.codec.json;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.base64.Base64Decoder;
import net.hasor.neta.codec.json.JsonDecoder;
import net.hasor.neta.codec.json.JsonPathMatcher;
import net.hasor.neta.codec.json.JsonToken;
import static java.nio.charset.StandardCharsets.US_ASCII;

/**
 * 只解码文件内容。每 5 个字符输出一次，故意让 Base64 的四字符分组跨越两个分段。
 *
 * <pre>{@code
 * $.file.content -> SGVsb | G8= -> Base64Decoder -> Hello
 * }</pre>
 */
public class JsonBase64Example {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            var listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());
            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);

            String json = """
                    {"file":{"name":"demo.txt","content":"SGVsbG8="}}
                    """;
            peer.getOutputStream().write(json.getBytes(US_ASCII));
            String result = new String(peer.getInputStream().readNBytes(5), US_ASCII);
            if (!StringUtils.equals(result, "Hello")) {
                throw new IOException(result);
            }
            System.out.println(result);
        }
    }

    public static ProtoInitializer initializer() {
        var content = JsonPathMatcher.compile("$.file.content");
        ProtoHandler<JsonToken, ByteBuf> select = (context, source, target) -> {
            while (source.hasMore() && target.hasSlot()) {
                var token = source.takeMessage();
                if (!content.matches(token.getPath())) {
                    continue;
                }

                // 短字符串只有一个事件，长字符串在 END_STRING 时才结束。
                switch (token.getType()) {
                    case VALUE_STRING -> target.offerMessage(ByteBuf.last(bytes(token)));
                    case STRING_CONTENT -> target.offerMessage(bytes(token));
                    case END_STRING -> target.offerMessage(ByteBuf.LAST);
                    default -> {
                    }
                }
            }
            return ProtoStatus.Next;
        };
        return ctx -> ctx.nextDecoder("json", new JsonDecoder(5))//
                .nextDecoder("content", select)//
                .nextDecoder("base64", new Base64Decoder())//
                .nextDecoder("reply", (context, source, target) -> {
                    while (source.hasMore()) {
                        context.sendData(source.takeMessage());
                    }
                    return ProtoStatus.Next;
                });
    }

    private static ByteBuf bytes(JsonToken token) {
        return ByteBuf.wrap(token.getValue().toString().getBytes(US_ASCII));
    }
}
