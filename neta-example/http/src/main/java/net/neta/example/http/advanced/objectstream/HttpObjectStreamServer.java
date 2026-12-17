/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 */
package net.neta.example.http.advanced.objectstream;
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
 * 不装聚合器，逐个处理请求行、请求头和正文。最后一个内容对象也可能携带数据。
 * <pre>{@code
 * POST /body -> HttpRequest -> LastHttpHeaders -> HttpContent -> HttpContent -> LastHttpContent
 *                                                 AAAA           BBBB           CCCC
 * }</pre>
 */
public class HttpObjectStreamServer {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 0);
        var soConfig = TcpProvider.newConfig();

        // 每个正文对象最多 4 字节，实际分段还取决于数据到达的时机。
        ProtoInitializer initializer = HttpBoot.server().http1(h -> h.maxChunkSize(4)).onHttp(ctx -> {
            // 保留原始 HttpObject 流，直接交给订阅者。
        }).build();

        //
        try (NetManager neta = new NetManager()) {
            neta.subscribe(PlayLoad::isInbound, payload -> {
                if (!(payload.getData() instanceof HttpObject part)) {
                    return;
                }

                try {
                    if (part instanceof HttpRequest request) {
                        System.out.println("HttpRequest      " + request.method() + " " + request.uri());
                    } else if (part instanceof HttpHeaders headers) {
                        String type = headers instanceof LastHttpHeaders ? "LastHttpHeaders" : "HttpHeaders";
                        System.out.println(type + "  " + headers.getString(HttpHeaderNames.CONTENT_TYPE));
                    } else if (part instanceof HttpContent content) {
                        var data = content.content();
                        String text = data.getString(0, data.readableBytes(), StandardCharsets.US_ASCII);
                        if (content instanceof LastHttpContent) {
                            System.out.println("LastHttpContent  " + text);
                            var channel = (NetChannel) payload.getSource();
                            channel.sendData(new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.NO_CONTENT));
                        } else {
                            System.out.println("HttpContent      " + text);
                        }
                    }
                } finally {
                    part.release();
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
