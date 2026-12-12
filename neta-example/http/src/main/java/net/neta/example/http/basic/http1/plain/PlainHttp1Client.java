/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 */
package net.neta.example.http.basic.http1.plain;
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
import net.neta.example.http.support.TomcatServer;

/** 演示发送请求与读取响应。 */
public class PlainHttp1Client {
    public static void main(String[] args) throws Exception {
        var soConfig = TcpProvider.newConfig();

        //
        ProtoInitializer initializer = ctx -> {
            ctx.addLast("http1", new HttpClientDuplex());
            ctx.addLast("aggregator", new HttpClientDuplexAggregator(1_048_576));
        };

        //
        try (var peer = TomcatServer.startHttp1(false); NetManager neta = new NetManager()) {
            var replies = new ArrayBlockingQueue<String>(2);
            neta.subscribe(PlayLoad::isInbound, p -> {
                if (!p.isSuccess()) {
                    System.err.println(p.getError());
                } else if (p.getData() instanceof FullHttpResponse res) {
                    try {
                        String body = new String(res.content().asByteArray(), StandardCharsets.UTF_8);
                        replies.add(res.protocolVersion() + " " + res.status().code() + " " + body);
                    } finally {
                        res.release();
                    }
                }
            });

            //
            var channel = neta.connectSync(peer.getAddress(), initializer, soConfig);
            var request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/hello");
            request.setHeader(HttpHeaderNames.HOST, "localhost");
            channel.sendData(request);
            String reply = replies.poll(10, TimeUnit.SECONDS);
            if (!StringUtils.equals("HTTP/1.1 200 hello", reply)) {
                throw new IOException("unexpected response: " + reply);
            }
            System.out.println(reply);
        }
    }
}
