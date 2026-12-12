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
import java.security.KeyStore;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.io.FileUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.QuicConnectionCloseException;
import net.hasor.neta.channel.transport.quic.QuicErrorCode;
import net.hasor.neta.channel.transport.quic.QuicProvider;
import net.hasor.neta.channel.transport.quic.QuicTicketPolicy;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h3.Http3ConnectionHandler;
import net.hasor.neta.codec.http.h3.Http3FrameDuplex;
import net.hasor.neta.codec.http.h3.Http3ObjectDuplex;
import net.hasor.neta.codec.http.h3.Http3Settings;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslUtils;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.http3.client.HTTP3Client;
import org.eclipse.jetty.http3.client.HTTP3ClientQuicConfiguration;
import org.eclipse.jetty.http3.client.transport.HttpClientTransportOverHTTP3;
import org.eclipse.jetty.io.ClientConnector;
import org.eclipse.jetty.quic.quiche.client.QuicheClientQuicConfiguration;
import org.eclipse.jetty.quic.quiche.client.QuicheTransport;
import org.eclipse.jetty.util.ssl.SslContextFactory;

/** 演示请求处理与响应发送。 */
public class TlsHttp3Server {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 0);
        var soConfig = QuicProvider.newConfig();
        soConfig.setSslConfig(createSslConfig());
        soConfig.setTicketPolicy(QuicTicketPolicy.REJECT);
        var settings = Http3Settings.defaultLocalSettings(true);

        //
        ProtoInitializer initializer = new Http3ConnectionHandler(settings, ctx -> {
            ctx.addLast("quic-bytes", new QuicMessageByteBufDuplex());
            ctx.addLast("h3-frame", new Http3FrameDuplex(true, settings));
            ctx.addLast("h3-object", new Http3ObjectDuplex(true, settings));
            ctx.addLast("aggregator", new HttpServerDuplexAggregator(1_048_576));
        });

        //
        Path pemDir = Files.createTempDirectory("neta-jetty-h3-");
        try (NetManager neta = new NetManager()) {
            neta.subscribe(PlayLoad::isInbound, payload -> {
                if (!payload.isSuccess()) {
                    Throwable error = payload.getError();
                    if (!(error instanceof QuicConnectionCloseException close && close.getErrorCode() == QuicErrorCode.NO_ERROR)) {
                        System.err.println(error);
                    }
                } else if (payload.getData() instanceof FullHttpRequest request) {
                    try {
                        System.out.println(request.protocolVersion() + " " + request.method() + " " + request.uri());
                        byte[] body = "hello".getBytes(StandardCharsets.UTF_8);
                        var response = new DefaultFullHttpResponse(request.protocolVersion(), HttpStatus.OK, ByteBuf.wrap(body));
                        response.setHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(body.length));
                        response.setHeader(HttpHeaderNames.CONTENT_TYPE, "text/plain; charset=utf-8");
                        var channel = (NetChannel) payload.getSource();
                        channel.sendData(response);
                    } finally {
                        request.release();
                    }
                }
            });
            var listener = neta.bind(address, initializer, soConfig);
            int port = listener.getListenPort();

            //
            var connector = new ClientConnector();
            connector.setSslContextFactory(createPeerTrust());
            var quic = HTTP3ClientQuicConfiguration.configure(new QuicheClientQuicConfiguration(pemDir));
            var http3 = new HTTP3Client(quic, connector);
            var client = new HttpClient(new HttpClientTransportOverHTTP3(http3, new QuicheTransport(quic)));

            try {
                client.start();
                var reply = client.newRequest("https://localhost:" + port + "/hello").timeout(10, TimeUnit.SECONDS).send();
                if (reply.getVersion() != org.eclipse.jetty.http.HttpVersion.HTTP_3 || reply.getStatus() != 200 || !StringUtils.equals("hello", reply.getContentAsString())) {
                    throw new IOException("unexpected response: " + reply);
                }
                System.out.println(reply.getVersion() + " " + reply.getStatus() + " " + reply.getContentAsString());
            } finally {
                client.stop();
            }
        } finally {
            FileUtils.deleteDirectory(pemDir.toFile());
        }
    }

    private static SslConfig createSslConfig() {
        var sslConfig = new SslConfig();
        sslConfig.setAuthType(SslAuthKeyType.PEM);
        sslConfig.setPemCertChain("ssl/server.crt");
        sslConfig.setPemPrivate("ssl/server.pem");
        sslConfig.setAppProtocol(new String[] { "h3" });
        return sslConfig;
    }

    private static SslContextFactory.Client createPeerTrust() throws Exception {
        var trust = KeyStore.getInstance(KeyStore.getDefaultType());
        trust.load(null, null);
        try (var ca = TlsHttp3Server.class.getResourceAsStream("/ssl/ca.crt")) {
            trust.setCertificateEntry("demo-ca", SslUtils.toX509Certificates(ca)[0]);
        }
        var tls = new SslContextFactory.Client();
        tls.setTrustStore(trust);
        return tls;
    }
}
