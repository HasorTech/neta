/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 */
package net.neta.example.http.basic.http2.h2c;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;

/** HTTP/1.1 Upgrade 到 HTTP/2。 */
public class H2cUpgradeServer {
    public static void main(String[] args) throws Exception {
        ProtoInitializer initializer = HttpBoot.server().http1(h1 -> h1.h2c(true)).onHttp(ctx -> {
            ctx.addLastDecoder("request", new HttpRequestAggregator(4096));
            ctx.addLastDecoder("hello", hello());
        }).build();

        try (NetManager neta = new NetManager()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer, TcpProvider.newConfig());

            // JDK 客户端通过 HTTP/1.1 Upgrade 发起明文 HTTP/2 请求。
            var client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_2).connectTimeout(Duration.ofSeconds(5)).build();
            var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + listener.getListenPort() + "/hello")).timeout(Duration.ofSeconds(10)).build();
            var reply = client.send(request, HttpResponse.BodyHandlers.ofString());
            if (reply.version() != HttpClient.Version.HTTP_2 || reply.statusCode() != 200 || !StringUtils.equals("hello", reply.body())) {
                throw new IOException("unexpected h2c response: " + reply);
            }
            System.out.println("h2c " + reply.version() + " " + reply.statusCode() + " " + reply.body());
        }
    }

    private static ProtoHandler<FullHttpRequest, Object> hello() {
        return (context, source, target) -> {
            while (source.hasMore()) {
                var request = source.takeMessage();
                try {
                    var response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, ByteBuf.wrap("hello".getBytes(StandardCharsets.UTF_8)));
                    response.streamId(request.streamId());
                    context.sendData(response);
                } finally {
                    request.release();
                }
            }
            return ProtoStatus.Next;
        };
    }
}
