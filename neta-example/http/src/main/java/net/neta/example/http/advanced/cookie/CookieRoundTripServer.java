/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 */
package net.neta.example.http.advanced.cookie;
import java.io.IOException;
import java.net.InetSocketAddress;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.cookie.CookieDecoder;
import net.hasor.neta.codec.http.cookie.DefaultCookie;
import net.hasor.neta.codec.http.cookie.ServerCookieEncoder;
import okhttp3.Cookie;
import okhttp3.OkHttpClient;
import okhttp3.Request;

/**
 * 首次访问时服务端设置主题，第二次访问时从请求中读取主题。
 * <pre>{@code
 * Client                     Server
 *   | ---- GET /theme -------> |
 *   | <--- Set-Cookie -------- |  theme=dark; Path=/
 *   | ---- Cookie -----------> |  theme=dark
 * }</pre>
 */
public class CookieRoundTripServer {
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
                        var response = new DefaultFullHttpResponse(request.protocolVersion(), HttpStatus.NO_CONTENT);
                        var cookies = CookieDecoder.decode(request.getString(HttpHeaderNames.COOKIE));
                        var theme = cookies.stream().filter(c -> StringUtils.equals("theme", c.name())).findFirst();

                        if (theme.isEmpty()) {
                            var cookie = new DefaultCookie("theme", "dark");
                            cookie.setPath("/");
                            response.setHeader(HttpHeaderNames.SET_COOKIE, ServerCookieEncoder.encode(cookie));
                        } else {
                            System.out.println("服务端读取主题  " + theme.get().value());
                        }

                        var channel = (NetChannel) payload.getSource();
                        channel.sendData(response);
                    } finally {
                        request.release();
                    }
                }
            });

            //
            var listener = neta.bind(address, initializer, soConfig);
            visitTwice(listener.getListenPort());
        }
    }

    private static void visitTwice(int port) throws IOException {
        var client = new OkHttpClient();
        var request = new Request.Builder().url("http://127.0.0.1:" + port + "/theme").build();

        // Set-Cookie 包含作用路径，客户端回传时只带名称和值。
        Cookie theme;
        try (var response = client.newCall(request).execute()) {
            var cookies = Cookie.parseAll(request.url(), response.headers());
            if (response.code() != 204 || cookies.size() != 1) {
                throw new IOException(response.toString());
            }
            theme = cookies.get(0);
            System.out.println("第一次响应  Set-Cookie: " + response.header("Set-Cookie"));
        }

        String value = theme.name() + "=" + theme.value();
        var next = request.newBuilder().header("Cookie", value).build();
        System.out.println("第二次请求  Cookie: " + value);
        try (var response = client.newCall(next).execute()) {
            if (response.code() != 204 || response.header("Set-Cookie") != null) {
                throw new IOException(response.toString());
            }
        }
    }
}
