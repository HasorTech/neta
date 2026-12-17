/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 */
package net.neta.example.http.advanced.aggregation;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.RequestBody;

/**
 * 与 objectstream 发送相同的正文。聚合器收到最后一个片段后，订阅者一次拿到完整请求。
 * <pre>{@code
 * POST /body -> AAAA + BBBB + CCCC -> HttpRequestAggregator -> FullHttpRequest
 *                                                              AAAABBBBCCCC
 * }</pre>
 */
public class RequestAggregationServer {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 0);
        var soConfig = TcpProvider.newConfig();

        // 解码器每次最多输出 4 字节正文，聚合器限制整个请求的正文大小。
        ProtoInitializer initializer = HttpBoot.server().http1(h -> h.maxChunkSize(4)).onHttp(ctx -> {
            ctx.addLastDecoder("request", new HttpRequestAggregator(1024));
        }).build();

        //
        try (NetManager neta = new NetManager()) {
            neta.subscribe(PlayLoad::isInbound, payload -> {
                if (payload.getData() instanceof FullHttpRequest request) {
                    try {
                        var data = request.content();
                        System.out.println("FullHttpRequest  " + request.method() + " " + request.uri());
                        System.out.println("完整正文  " + data.getString(0, data.readableBytes(), StandardCharsets.US_ASCII));

                        var channel = (NetChannel) payload.getSource();
                        channel.sendData(new DefaultFullHttpResponse(request.protocolVersion(), HttpStatus.NO_CONTENT));
                    } finally {
                        request.release();
                    }
                }
            });

            //
            var listener = neta.bind(address, initializer, soConfig);
            postBody(listener.getListenPort());
        }
    }

    private static void postBody(int port) throws IOException {
        var body = RequestBody.create("AAAABBBBCCCC", MediaType.get("text/plain"));
        var request = new Request.Builder().url("http://127.0.0.1:" + port + "/body").post(body).build();
        try (var response = new OkHttpClient().newCall(request).execute()) {
            if (response.code() != 204) {
                throw new IOException(response.toString());
            }
        }
    }
}
