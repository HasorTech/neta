/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 */
package net.neta.example.http.basic.http2.tls;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.Http2FrameDuplex;
import net.hasor.neta.codec.http.h2.Http2ObjectDuplex;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import net.hasor.neta.codec.ssl.SslUtils;
import okhttp3.OkHttpClient;
import okhttp3.Protocol;
import okhttp3.Request;

/** 演示请求处理与响应发送。 */
public class TlsHttp2Server {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 0);
        var soConfig = TcpProvider.newConfig();
        var sslConfig = createSslConfig();

        //
        ProtoInitializer initializer = ctx -> {
            ctx.addLast("tls", new SslDuplex(sslConfig));
            ctx.addLast("h2-frame", new Http2FrameDuplex(true));
            ctx.addLast("h2-object", new Http2ObjectDuplex(true));
            ctx.addLast("aggregator", new HttpServerDuplexAggregator(1_048_576));
        };

        //
        try (NetManager neta = new NetManager()) {
            neta.subscribe(PlayLoad::isInbound, payload -> {
                if (!payload.isSuccess()) {
                    System.err.println(payload.getError());
                } else if (payload.getData() instanceof FullHttpRequest request) {
                    try {
                        System.out.println(request.protocolVersion() + " " + request.method() + " " + request.uri());
                        byte[] body = "hello".getBytes(StandardCharsets.UTF_8);
                        var response = new DefaultFullHttpResponse(request.protocolVersion(), HttpStatus.OK, ByteBuf.wrap(body));
                        response.setHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(body.length));
                        response.setHeader(HttpHeaderNames.CONTENT_TYPE, "text/plain; charset=utf-8");
                        response.streamId(request.streamId());
                        var channel = (NetChannel) payload.getSource();
                        channel.sendData(response);
                    } finally {
                        request.release();
                    }
                }
            });
            var listener = neta.bind(address, initializer, soConfig);
            int port = listener.getListenPort();

            // Use an independent HTTP implementation to exercise the Neta server.
            var builder = new OkHttpClient.Builder().callTimeout(10, TimeUnit.SECONDS);
            trustDemoCa(builder);
            var client = builder.build();
            var request = new Request.Builder().url("https://localhost:" + port + "/hello").build();
            try (var response = client.newCall(request).execute()) {
                String body = response.body().string();
                if (response.protocol() != Protocol.HTTP_2 || response.code() != 200 || !StringUtils.equals("hello", body)) {
                    throw new IOException("unexpected response: " + response + " " + body);
                }
                System.out.println(response.protocol() + " " + response.code() + " " + body);
            }
        }
    }

    private static SslConfig createSslConfig() {
        var sslConfig = new SslConfig();
        sslConfig.setAuthType(SslAuthKeyType.PEM);
        sslConfig.setPemCertChain("ssl/server.crt");
        sslConfig.setPemPrivate("ssl/server.pem");
        sslConfig.setAppProtocol(new String[] { "h2" });
        return sslConfig;
    }

    private static void trustDemoCa(OkHttpClient.Builder client) throws Exception {
        var trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
        trustStore.load(null, null);
        try (var certificate = TlsHttp2Server.class.getResourceAsStream("/ssl/ca.crt")) {
            trustStore.setCertificateEntry("demo-ca", SslUtils.toX509Certificates(certificate)[0]);
        }

        var trustFactory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trustFactory.init(trustStore);
        var trust = (X509TrustManager) trustFactory.getTrustManagers()[0];
        var tls = SSLContext.getInstance("TLS");
        tls.init(null, new TrustManager[] { trust }, null);
        client.sslSocketFactory(tls.getSocketFactory(), trust);
    }
}
