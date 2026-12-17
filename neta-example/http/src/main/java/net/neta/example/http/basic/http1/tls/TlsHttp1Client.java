/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 */
package net.neta.example.http.basic.http1.tls;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import net.hasor.neta.codec.ssl.SslUtils;
import net.neta.example.http.support.TomcatServer;

/** 演示发送请求与读取响应。 */
public class TlsHttp1Client {
    public static void main(String[] args) throws Exception {
        var soConfig = TcpProvider.newConfig();
        var sslConfig = createSslConfig();

        //
        ProtoInitializer pipeline = HttpBoot.client()//
                .http1()//
                .onHttp(http -> {
                    http.nextDuplex("aggregator", new HttpClientDuplexAggregator(1_048_576));
                }).build();
        ProtoInitializer initializer = ctx -> {
            ctx.nextDuplex("ssl", new SslDuplex(sslConfig))//
                    .nextInitializer(pipeline);
        };

        //
        try (var peer = TomcatServer.startHttp1(true); NetManager neta = new NetManager()) {
            var replies = new ArrayBlockingQueue<String>(2);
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

    private static SslConfig createSslConfig() throws GeneralSecurityException, IOException {
        var sslConfig = new SslConfig();
        var trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
        trustStore.load(null, null);
        try (var certificate = TlsHttp1Client.class.getResourceAsStream("/ssl/ca.crt")) {
            trustStore.setCertificateEntry("demo-ca", SslUtils.toX509Certificates(certificate)[0]);
        }
        sslConfig.setKeyStore(trustStore);
        sslConfig.setEndpointAlgorithm("HTTPS");
        sslConfig.setPeerHost("localhost");
        sslConfig.setAppProtocol(new String[] { "http/1.1" });
        return sslConfig;
    }
}
