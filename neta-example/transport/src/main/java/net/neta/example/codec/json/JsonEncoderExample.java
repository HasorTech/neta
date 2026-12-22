/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.codec.json;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.json.JsonEncoder;
import net.hasor.neta.codec.json.JsonPath;
import net.hasor.neta.codec.json.JsonToken;
import static java.nio.charset.StandardCharsets.UTF_8;
import static net.hasor.neta.codec.json.JsonTokenType.*;

/**
 * 逐项发送数组。编码器根据事件顺序写入括号、逗号和引号。
 *
 * <pre>{@code
 * START_ARRAY -> "Tom" -> "Jerry" -> END_ARRAY
 * ["Tom","Jerry"]
 * }</pre>
 */
public class JsonEncoderExample {
    public static void main(String[] args) throws Exception {
        ProtoInitializer initializer = ctx -> ctx.nextEncoder("json", new JsonEncoder());
        try (NetManager neta = new NetManager(); ServerSocket server = new ServerSocket()) {
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            server.setSoTimeout(5000);
            var channel = neta.connectSync(server.getLocalSocketAddress(), initializer, TcpProvider.newConfig());

            try (Socket peer = server.accept()) {
                peer.setSoTimeout(5000);
                JsonPath root = JsonPath.ROOT;
                channel.sendData(new JsonToken(START_ARRAY, root));
                channel.sendData(new JsonToken(VALUE_STRING, root.index(0), "Tom"));
                channel.sendData(new JsonToken(VALUE_STRING, root.index(1), "Jerry"));
                channel.sendData(new JsonToken(END_ARRAY, root));

                String expected = "[\"Tom\",\"Jerry\"]";
                String reply = new String(peer.getInputStream().readNBytes(expected.length()), UTF_8);
                if (!StringUtils.equals(reply, expected)) {
                    throw new IOException(reply);
                }
                System.out.println(reply);
            }
        }
    }
}
