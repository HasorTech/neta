/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 */
package net.neta.example.http.basic.http1.plain;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import okhttp3.OkHttpClient;
import okhttp3.Protocol;
import okhttp3.Request;

/** 演示请求处理与响应发送。 */
public class PlainHttp1Server {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 0);
        var soConfig = TcpProvider.newConfig();

        //
        ProtoInitializer initializer = ctx -> {
            ctx.addLast("http1", new HttpServerDuplex());
            ctx.addLast("aggregator", new HttpServerDuplexAggregator(1_048_576));
        };

        //
        try (NetManager neta = new NetManager()) {
            neta.subscribe(PlayLoad::isInbound, payload -> {
                if (!payload.isSuccess()) {
                    System.err.println(payload.getError());
                } else if (payload.getData() instanceof FullHttpRequest req) {
                    try {
                        System.out.println(req.protocolVersion() + " " + req.method() + " " + req.uri());
                        byte[] body = "hello".getBytes(StandardCharsets.UTF_8);
                        var response = new DefaultFullHttpResponse(req.protocolVersion(), HttpStatus.OK, ByteBuf.wrap(body));
                        response.setHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(body.length));
                        response.setHeader(HttpHeaderNames.CONTENT_TYPE, "text/plain; charset=utf-8");
                        var channel = (NetChannel) payload.getSource();
                        channel.sendData(response);
                    } finally {
                        req.release();
                    }
                }
            });
            NetListen listener = neta.bind(address, initializer, soConfig);
            int port = listener.getListenPort();

            // Use an independent HTTP implementation to exercise the Neta server.
            var builder = new OkHttpClient.Builder().callTimeout(10, TimeUnit.SECONDS);
            var client = builder.build();
            var request = new Request.Builder().url("http://localhost:" + port + "/hello").build();
            try (var response = client.newCall(request).execute()) {
                String body = response.body().string();
                if (response.protocol() != Protocol.HTTP_1_1 || response.code() != 200 || !StringUtils.equals("hello", body)) {
                    throw new IOException("unexpected response: " + response + " " + body);
                }
                System.out.println(response.protocol() + " " + response.code() + " " + body);
            }
        }
    }
}
