/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.codec.json;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.Socket;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.json.JsonDecoder;
import net.hasor.neta.codec.json.JsonPathMatcher;
import net.hasor.neta.codec.json.JsonTokenType;
import net.hasor.neta.codec.string.StringEncoder;
import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * 两层数组中只选取对象属性 "0" 下的 name。打印路径和 JSON Pointer 对比数字字段与下标。
 *
 * <pre>{@code
 * $.users[0][0]['0'].name  -> Tom
 * $.users[1][0]['0'].name  -> Jerry
 * }</pre>
 */
public class JsonPathExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            var listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());
            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);

            String json = """
                    {"users":[[{"0":{"name":"Tom"}}],[{"0":{"name":"Jerry"}}]]}
                    """;
            peer.getOutputStream().write(json.getBytes(UTF_8));
            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), UTF_8));
            if (!StringUtils.equals(replies.readLine(), "Tom") || !StringUtils.equals(replies.readLine(), "Jerry")) {
                throw new IOException("未收到两个名字");
            }
        }
    }

    public static ProtoInitializer initializer() {
        var names = JsonPathMatcher.compile("$.users[*][*]['0'].name");
        return ctx -> ctx.nextDecoder("json", new JsonDecoder())//
                .nextEncoder("text", new StringEncoder(UTF_8))//
                .nextDecoder("names", (context, source, target) -> {
                    while (source.hasMore()) {
                        var token = source.takeMessage();
                        var path = token.getPath();
                        if (token.getType() == JsonTokenType.VALUE_STRING && names.matches(path)) {
                            System.out.println(path + "  " + path.toPointer() + "  " + token.getValue());
                            context.sendData(token.getValue() + "\n");
                        }
                    }
                    return ProtoStatus.Next;
                });
    }
}
