/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 */
package net.neta.example.http.basic.http2.plain;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.Http2FrameDuplex;
import net.hasor.neta.codec.http.h2.Http2ObjectDuplex;
import net.neta.example.http.support.TomcatServer;

/** 演示发送请求与读取响应。 */
public class PlainHttp2Client {
    public static void main(String[] args) throws Exception {
        var replies = new ArrayBlockingQueue<String>(2);
        var soConfig = TcpProvider.newConfig();

        //
        ProtoInitializer initializer = ctx -> {
            ctx.addLast("h2-frame", new Http2FrameDuplex(false));
            ctx.addLast("h2-object", new Http2ObjectDuplex(false));
            ctx.addLast("aggregator", new HttpClientDuplexAggregator(1_048_576));
        };

        //
        try (var peer = TomcatServer.startHttp2(false); NetManager neta = new NetManager()) {
            neta.subscribe(PlayLoad::isInbound, payload -> {
                if (!payload.isSuccess()) {
                    System.err.println(payload.getError());
                } else if (payload.getData() instanceof FullHttpResponse response) {
                    try {
                        String body = new String(response.content().asByteArray(), StandardCharsets.UTF_8);
                        replies.add(response.protocolVersion() + " " + response.status().code() + " " + body);
                    } finally {
                        response.release();
                    }
                }
            });

            //
            var channel = neta.connectSync(peer.getAddress(), initializer, soConfig);
            var request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/hello");
            request.setHeader(HttpHeaderNames.HOST, "localhost");
            request.scheme("http");
            request.streamId(1);
            channel.sendData(request);
            String reply = replies.poll(10, TimeUnit.SECONDS);
            if (!StringUtils.equals("HTTP/2.0 200 hello", reply)) {
                throw new IOException("unexpected response: " + reply);
            }
            System.out.println(reply);
        }
    }
}
