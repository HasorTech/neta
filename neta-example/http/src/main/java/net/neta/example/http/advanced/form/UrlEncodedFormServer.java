/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 */
package net.neta.example.http.advanced.form;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import okhttp3.FormBody;
import okhttp3.OkHttpClient;
import okhttp3.Request;

/**
 * 解析 application/x-www-form-urlencoded 表单。值中的 {@code +} 和 {@code &} 在传输时会被转义。
 * <pre>{@code
 * FormBody -> POST /form -> FullHttpRequest -> name = 小明
 *                                           -> note = A+B & C
 * }</pre>
 */
public class UrlEncodedFormServer {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 0);
        var soConfig = TcpProvider.newConfig();

        //
        ProtoInitializer initializer = HttpBoot.server().http1().onHttp(ctx -> {
            ctx.addLastDecoder("request", new HttpRequestAggregator());
        }).build();

        //
        try (NetManager neta = new NetManager()) {
            neta.subscribe(PlayLoad::isInbound, payload -> {
                if (payload.getData() instanceof FullHttpRequest request) {
                    try {
                        var data = request.content();
                        String form = data.getString(0, data.readableBytes(), StandardCharsets.UTF_8);
                        System.out.println("表单原文  " + form);

                        // 先分出字段，再分别解码，避免把值中的 %26 当成字段分隔符。
                        for (String field : StringUtils.split(form, '&')) {
                            String name = URLDecoder.decode(StringUtils.substringBefore(field, "="), StandardCharsets.UTF_8);
                            String value = URLDecoder.decode(StringUtils.substringAfter(field, "="), StandardCharsets.UTF_8);
                            System.out.println(name + " = " + value);
                        }

                        var channel = (NetChannel) payload.getSource();
                        channel.sendData(new DefaultFullHttpResponse(request.protocolVersion(), HttpStatus.NO_CONTENT));
                    } finally {
                        request.release();
                    }
                }
            });

            //
            var listener = neta.bind(address, initializer, soConfig);
            postForm(listener.getListenPort());
        }
    }

    private static void postForm(int port) throws IOException {
        var form = new FormBody.Builder().add("name", "小明").add("note", "A+B & C").build();
        var request = new Request.Builder().url("http://127.0.0.1:" + port + "/form").post(form).build();
        try (var response = new OkHttpClient().newCall(request).execute()) {
            if (response.code() != 204) {
                throw new IOException(response.toString());
            }
        }
    }
}
