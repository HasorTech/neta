/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h3.interop;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.quic.QuicSoConfig;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.channel.transport.quic.QuicVersion;
import net.hasor.neta.channel.transport.quic.real.KwikHttp3Peer;
import net.hasor.neta.codec.http.HttpContent;
import net.hasor.neta.codec.http.HttpRequest;
import net.hasor.neta.codec.http.h3.Http3ConnectionHandler;
import net.hasor.neta.codec.http.h3.Http3Settings;
import net.hasor.neta.codec.http.h3.Http3TicketPolicy;
import net.hasor.neta.codec.ssl.SslCertConfig;
import net.hasor.neta.codec.ssl.SslUtils;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tech.kwik.core.QuicConnection;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(30)
class Http3EarlyRequestInteropTest {

    @ParameterizedTest
    @ValueSource(strings = { "VERSION_1", "VERSION_2" })
    void ordinaryBindDeliversEarlyBodyOnceAndFallsBackOnTicketReuse(String version) throws Exception {
        Path resources = Path.of("../neta-core/src/test/resources/ssl/ca").toAbsolutePath().normalize();
        var config = new QuicSoConfig().setQuicVersion(version.equals("VERSION_1") ? QuicVersion.V1 : QuicVersion.V2);
        var ssl = new SslCertConfig();
        ssl.setSniHostName("localhost");
        ssl.setAppProtocol(new String[] { "h3" });
        try (var cert = Files.newInputStream(resources.resolve("server.crt")); var key = Files.newInputStream(resources.resolve("server.pem"))) {
            ssl.setCertChainDirect(SslUtils.toX509Certificates(cert));
            ssl.setPrivateKeyDirect(SslUtils.toPrivateKey(key, null));
        }
        config.setSslConfig(ssl);
        var paths = new LinkedBlockingQueue<String>();
        var bodies = new LinkedBlockingQueue<String>();
        var manager = new NetManager();

        try {
            var settings = Http3Settings.defaultLocalSettings(true);
            config.setTicketPolicy(new Http3TicketPolicy(settings));
            ProtoInitializer initializer = Http3ConnectionHandler.withDefaults(settings, ctx -> {
                if (ctx.getChannel() instanceof QuicStreamChannel stream && stream.isBidi()) {
                    stream.subscribe(event -> event.isInbound() && event.isSuccess(), SubscribeMode.SYNC, event -> {
                        if (event.getData() instanceof HttpRequest request) {
                            paths.add(request.uri());
                        } else if (event.getData() instanceof HttpContent content && content.content().readableBytes() > 0) {
                            bodies.add(new String(content.content().asByteArray(), StandardCharsets.US_ASCII));
                        }
                    });
                }
            });
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), initializer, config);
            var wireVersion = version.equals("VERSION_1") ? QuicConnection.QuicVersion.V1 : QuicConnection.QuicVersion.V2;
            KwikHttp3Peer.exchange(listener.getListenPort(), wireVersion, ssl.getCertChainDirect()[0], true, false, path -> {
                assertEquals("/", paths.poll(5, TimeUnit.SECONDS));
                assertEquals("payload:" + path, bodies.poll(5, TimeUnit.SECONDS));
            });
            assertTrue(paths.isEmpty() && bodies.isEmpty());
        } finally {
            manager.shutdown();
        }
    }

}
