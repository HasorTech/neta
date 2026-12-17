/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 */
package net.neta.example.http.basic.http3.plain;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicProvider;
import net.hasor.neta.codec.http.*;

/** 演示发送请求与读取响应。 */
public class PlainHttp3Client {
    public static void main(String[] args) throws Exception {
        var replies = new ArrayBlockingQueue<String>(3);
        var soConfig = QuicProvider.newConfig();
        System.out.println("Neta private plaintext QUIC");

        //
        ProtoInitializer initializer = HttpBoot.client().http3().onHttp(ctx -> {
            ctx.addLast("aggregator", new HttpClientDuplexAggregator(1_048_576));
        }).build();

        //
        try (NetManager server = new NetManager(); NetManager neta = new NetManager()) {
            var address = new InetSocketAddress("127.0.0.1", PlainHttp3Server.listen(server));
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

            var connection = (QuicChannel) neta.connectSync(address, initializer, soConfig);
            var channel = connection.newBidiStreamSync();
            var request = new DefaultFullHttpRequest(HttpVersion.HTTP_3_0, HttpMethod.GET, "/hello");
            request.setHeader(HttpHeaderNames.HOST, "localhost");
            request.scheme("http");
            channel.sendData(request);
            String reply = replies.poll(10, TimeUnit.SECONDS);
            if (!StringUtils.equals("HTTP/3.0 200 hello", reply)) {
                throw new IOException("unexpected response: " + reply);
            }
            System.out.println(reply);
        }
    }
}
