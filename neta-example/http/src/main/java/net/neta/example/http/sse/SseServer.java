/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.http.sse;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.DefaultLastHttpContent;
import net.hasor.neta.codec.http.FullHttpRequest;
import net.hasor.neta.codec.http.HttpBoot;
import net.hasor.neta.codec.http.HttpRequestAggregator;
import net.hasor.neta.codec.http.sse.SseEvent;
import okhttp3.OkHttpClient;
import okhttp3.Protocol;
import okhttp3.Request;

/** 同一个端口接收 HTTP/1.1 和 HTTP/2 订阅，发送两条进度事件。 */
public class SseServer {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 0);

        // 只聚合订阅请求，响应逐条发送。
        ProtoInitializer initializer = HttpBoot.server().http1().http2().onSse(ctx -> {
            ctx.addLastDecoder("request", new HttpRequestAggregator());
        }).build();

        try (NetManager neta = new NetManager()) {
            neta.subscribe(PlayLoad::isInbound, payload -> {
                if (payload.getData() instanceof FullHttpRequest request) {
                    var channel = (NetChannel) payload.getSource();
                    long streamId = request.streamId();
                    System.out.println(request.protocolVersion() + " " + request.uri());
                    request.release();

                    // streamId 选中 HTTP/2 请求流，事件 id 标识每一次进度更新。
                    channel.sendData(new SseEvent("1", "progress", "50%", null).streamId(streamId));
                    channel.sendData(new SseEvent("2", "progress", "100%", null).streamId(streamId));
                    channel.sendData(new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(streamId));
                }
            });
            var listener = neta.bind(address, initializer, TcpProvider.newConfig());
            subscribe(listener.getListenPort(), Protocol.HTTP_1_1);
            subscribe(listener.getListenPort(), Protocol.H2_PRIOR_KNOWLEDGE);
        }
    }

    private static void subscribe(int port, Protocol protocol) throws IOException {
        var client = new OkHttpClient.Builder().protocols(List.of(protocol)).callTimeout(10, TimeUnit.SECONDS).build();
        var request = new Request.Builder().url("http://127.0.0.1:" + port + "/progress").header("Accept", "text/event-stream").build();
        try (var response = client.newCall(request).execute()) {
            var source = response.body().source();
            for (String line; (line = source.readUtf8Line()) != null; ) {
                System.out.println(line);
            }
        } finally {
            client.connectionPool().evictAll();
        }
    }
}
