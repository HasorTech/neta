/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 */
package net.neta.example.http.basic.http2.h2c;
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

/** 用 Neta 发起 HTTP/1.1 Upgrade，并在同一连接上发送后续 HTTP/2 请求。 */
public class H2cUpgradeClient {
    public static void main(String[] args) throws Exception {
        ProtoInitializer initializer = HttpBoot.client().http1(h1 -> h1.h2c(true)).onHttp(ctx -> {
            ctx.addLastDecoder("response", new HttpResponseAggregator(4096));
        }).build();

        try (var peer = TomcatServer.startHttp2(false); NetManager neta = new NetManager()) {
            var replies = subscribeReplies(neta);
            var channel = neta.connectSync(peer.getAddress(), initializer, TcpProvider.newConfig());

            // HTTP/1.1 的升级请求在 HTTP/2 中占用流 1。
            var upgrade = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/hello");
            upgrade.setHeader(HttpHeaderNames.HOST, "localhost");
            channel.sendData(upgrade);
            printReply(replies, 1);

            // 收到升级请求的响应后，在同一连接的流 3 上发送普通 HTTP/2 请求。
            var request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/hello");
            request.scheme("http").streamId(3);
            request.setHeader(HttpHeaderNames.HOST, "localhost");
            channel.sendData(request);
            printReply(replies, 3);
        }
    }

    private static ArrayBlockingQueue<String> subscribeReplies(NetManager neta) {
        var replies = new ArrayBlockingQueue<String>(2);
        neta.subscribe(PlayLoad::isInbound, payload -> {
            if (!payload.isSuccess()) {
                System.err.println(payload.getError());
            } else if (payload.getData() instanceof FullHttpResponse response) {
                try {
                    String body = new String(response.content().asByteArray(), StandardCharsets.UTF_8);
                    replies.add("stream " + response.streamId() + " " + response.protocolVersion() + " " + response.status().code() + " " + body);
                } finally {
                    response.release();
                }
            }
        });
        return replies;
    }

    private static void printReply(ArrayBlockingQueue<String> replies, long streamId) throws IOException, InterruptedException {
        String reply = replies.poll(10, TimeUnit.SECONDS);
        if (!StringUtils.equals("stream " + streamId + " HTTP/2.0 200 hello", reply)) {
            throw new IOException("unexpected upgrade response: " + reply);
        }
        System.out.println(reply);
    }
}
