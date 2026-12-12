/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 */
package net.neta.example.http.basic.http3.tls;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.io.FileUtils;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicConnectionCloseException;
import net.hasor.neta.channel.transport.quic.QuicErrorCode;
import net.hasor.neta.channel.transport.quic.QuicProvider;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h3.Http3ConnectionHandler;
import net.hasor.neta.codec.http.h3.Http3FrameDuplex;
import net.hasor.neta.codec.http.h3.Http3ObjectDuplex;
import net.hasor.neta.codec.http.h3.Http3Settings;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslUtils;
import org.eclipse.jetty.http3.server.HTTP3ServerConnectionFactory;
import org.eclipse.jetty.http3.server.HTTP3ServerQuicConfiguration;
import org.eclipse.jetty.quic.quiche.server.QuicheServerConnector;
import org.eclipse.jetty.quic.quiche.server.QuicheServerQuicConfiguration;
import org.eclipse.jetty.server.Handler;
import org.eclipse.jetty.server.Request;
import org.eclipse.jetty.server.Response;
import org.eclipse.jetty.util.Callback;
import org.eclipse.jetty.util.ssl.SslContextFactory;

/** 演示发送请求与读取响应。 */
public class TlsHttp3Client {
    public static void main(String[] args) throws Exception {
        var replies = new ArrayBlockingQueue<String>(1);
        var soConfig = QuicProvider.newConfig();
        soConfig.setSslConfig(createSslConfig());
        var settings = Http3Settings.defaultLocalSettings(false);

        //
        ProtoInitializer initializer = new Http3ConnectionHandler(settings, ctx -> {
            ctx.addLast("quic-bytes", new QuicMessageByteBufDuplex());
            ctx.addLast("h3-frame", new Http3FrameDuplex(false, settings));
            ctx.addLast("h3-object", new Http3ObjectDuplex(false, settings));
            ctx.addLast("aggregator", new HttpClientDuplexAggregator(1_048_576));
        });

        //
        Path pemDir = Files.createTempDirectory("neta-jetty-h3-");
        var peer = new org.eclipse.jetty.server.Server();
        try (NetManager neta = new NetManager()) {
            int port = startPeer(peer, pemDir);
            var address = new InetSocketAddress("127.0.0.1", port);
            neta.subscribe(PlayLoad::isInbound, payload -> {
                if (!payload.isSuccess()) {
                    Throwable error = payload.getError();
                    if (!(error instanceof QuicConnectionCloseException close && close.getErrorCode() == QuicErrorCode.NO_ERROR)) {
                        System.err.println(error);
                    }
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
            request.scheme("https");
            channel.sendData(request);
            String reply = replies.poll(10, TimeUnit.SECONDS);
            if (!StringUtils.equals("HTTP/3.0 200 hello", reply)) {
                throw new IOException("unexpected response: " + reply);
            }
            System.out.println(reply);
        } finally {
            try {
                peer.stop();
            } finally {
                FileUtils.deleteDirectory(pemDir.toFile());
            }
        }
    }

    private static SslConfig createSslConfig() throws GeneralSecurityException, IOException {
        var sslConfig = new SslConfig();
        var trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
        trustStore.load(null, null);
        try (var certificate = TlsHttp3Client.class.getResourceAsStream("/ssl/ca.crt")) {
            trustStore.setCertificateEntry("demo-ca", SslUtils.toX509Certificates(certificate)[0]);
        }
        sslConfig.setKeyStore(trustStore);
        sslConfig.setEndpointAlgorithm("HTTPS");
        sslConfig.setPeerHost("localhost");
        sslConfig.setAppProtocol(new String[] { "h3" });
        return sslConfig;
    }

    private static int startPeer(org.eclipse.jetty.server.Server peer, Path pemDir) throws Exception {
        char[] password = "demo-key".toCharArray();
        var keys = KeyStore.getInstance(KeyStore.getDefaultType());
        keys.load(null, null);
        try (var certificate = TlsHttp3Client.class.getResourceAsStream("/ssl/server.crt"); var key = TlsHttp3Client.class.getResourceAsStream("/ssl/server.pem")) {
            keys.setKeyEntry("localhost", SslUtils.toPrivateKey(key, null), password, SslUtils.toX509Certificates(certificate));
        }

        var tls = new SslContextFactory.Server();
        tls.setKeyStore(keys);
        tls.setKeyStorePassword(new String(password));
        var quic = HTTP3ServerQuicConfiguration.configure(new QuicheServerQuicConfiguration(pemDir));
        var connector = new QuicheServerConnector(peer, tls, quic, new HTTP3ServerConnectionFactory());
        connector.setHost("127.0.0.1");
        connector.setPort(0);
        peer.addConnector(connector);
        peer.setHandler(new Handler.Abstract() {
            @Override
            public boolean handle(Request request, Response response, Callback callback) {
                System.out.println("Jetty received " + request.getConnectionMetaData().getProtocol() + " " + request.getHttpURI().getPath());
                response.setStatus(200);
                response.write(true, StandardCharsets.UTF_8.encode("hello"), callback);
                return true;
            }
        });
        peer.start();
        return connector.getLocalPort();
    }
}
