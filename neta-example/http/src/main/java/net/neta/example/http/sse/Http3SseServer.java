/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 */
package net.neta.example.http.sse;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.concurrent.TimeUnit;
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
import net.hasor.neta.codec.http.DefaultLastHttpContent;
import net.hasor.neta.codec.http.FullHttpRequest;
import net.hasor.neta.codec.http.HttpBoot;
import net.hasor.neta.codec.http.HttpRequestAggregator;
import net.hasor.neta.codec.http.sse.SseEvent;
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

/** 在 HTTP/3 请求流上推送事件，再结束该流。 */
public class Http3SseServer {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 0);
        var soConfig = QuicProvider.newConfig();
        soConfig.setSslConfig(createSslConfig());
        soConfig.setTicketPolicy(QuicTicketPolicy.REJECT);

        //
        ProtoInitializer initializer = HttpBoot.server().http3().onSse(ctx -> {
            ctx.addLastDecoder("request", new HttpRequestAggregator());
        }).build();

        //
        try (NetManager neta = new NetManager()) {
            neta.subscribe(PlayLoad::isInbound, payload -> {
                if (!payload.isSuccess()) {
                    Throwable error = payload.getError();
                    if (!(error instanceof QuicConnectionCloseException close && close.getErrorCode() == QuicErrorCode.NO_ERROR)) {
                        System.err.println(error);
                    }
                } else if (payload.getData() instanceof FullHttpRequest request) {
                    System.out.println(request.protocolVersion() + " " + request.uri());
                    request.release();

                    // HTTP/3 的每个请求拥有独立的 QUIC 子流，直接在该子流上回复。
                    var stream = (NetChannel) payload.getSource();
                    stream.sendData(new SseEvent("1", "progress", "50%", null));
                    stream.sendData(new SseEvent("2", "progress", "100%", null));
                    stream.sendData(new DefaultLastHttpContent(ByteBuf.EMPTY));
                }
            });
            var listener = neta.bind(address, initializer, soConfig);
            subscribe(listener.getListenPort());
        }
    }

    private static void subscribe(int port) throws Exception {
        Path pemDir = Files.createTempDirectory("neta-jetty-h3-");
        try {
            var connector = new ClientConnector();
            connector.setSslContextFactory(createPeerTrust());
            var quic = HTTP3ClientQuicConfiguration.configure(new QuicheClientQuicConfiguration(pemDir));
            var http3 = new HTTP3Client(quic, connector);
            var client = new HttpClient(new HttpClientTransportOverHTTP3(http3, new QuicheTransport(quic)));

            try {
                client.start();
                var reply = client.newRequest("https://localhost:" + port + "/progress").headers(headers -> headers.put("Accept", "text/event-stream")).timeout(10, TimeUnit.SECONDS).send();
                if (reply.getVersion() != org.eclipse.jetty.http.HttpVersion.HTTP_3 || reply.getStatus() != 200) {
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
        try (var ca = Http3SseServer.class.getResourceAsStream("/ssl/ca.crt")) {
            trust.setCertificateEntry("demo-ca", SslUtils.toX509Certificates(ca)[0]);
        }
        var tls = new SslContextFactory.Client();
        tls.setTrustStore(trust);
        return tls;
    }
}
