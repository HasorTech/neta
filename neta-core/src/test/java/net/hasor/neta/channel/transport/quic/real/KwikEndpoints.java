/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real;
import java.net.DatagramSocket;
import java.security.KeyStore;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.transport.quic.*;
import net.hasor.neta.codec.ssl.SslCertConfig;
import tech.kwik.agent15.engine.TlsServerEngineFactory;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection;
import tech.kwik.core.impl.QuicClientConnectionImpl;
import tech.kwik.core.impl.Version;
import tech.kwik.core.log.Logger;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.server.ServerConnector;
import tech.kwik.core.server.impl.KwikFixtureServer;

/** Creates endpoints for real UDP tests using the published Kwik API. */
public final class KwikEndpoints {
    private KwikEndpoints() {
    }

    public static final String ALPN = "neta-quic-test";

    public static QuicClientConnection.Builder client(int port, QuicConnection.QuicVersion version) throws Exception {
        return client(port, version, QuicTlsTestSupport.certificate()[0]);
    }

    public static QuicClientConnection.Builder client(int port, QuicConnection.QuicVersion version, X509Certificate certificate) throws Exception {
        return configureClient(QuicClientConnection.newBuilder(), port, version, certificate);
    }

    public static QuicClientConnectionImpl.ExtendedBuilder extendedClient(int port, QuicConnection.QuicVersion version) throws Exception {
        return configureClient(QuicClientConnectionImpl.newExtendedBuilder(), port, version, QuicTlsTestSupport.certificate()[0]);
    }

    private static <B extends QuicClientConnection.Builder> B configureClient(B builder, int port, QuicConnection.QuicVersion version, X509Certificate certificate) throws Exception {
        var trust = KeyStore.getInstance("PKCS12");
        trust.load(null, null);
        trust.setCertificateEntry("localhost", certificate);
        builder.host("localhost").preferIPv4().port(port).applicationProtocol(ALPN).version(version).customTrustStore(trust).connectTimeout(Duration.ofSeconds(5));
        return builder;
    }

    public static ServerConnector server(DatagramSocket socket, QuicConnection.QuicVersion version) throws Exception {
        return server(socket, version, new NullLogger());
    }

    public static ServerConnector server(DatagramSocket socket, QuicConnection.QuicVersion version, Logger logger) throws Exception {
        return serverBuilder(socket, version, logger).build();
    }

    public static ServerConnector.Builder serverBuilder(DatagramSocket socket, QuicConnection.QuicVersion version, Logger logger) throws Exception {
        return serverBuilder(socket, version, logger, QuicTlsTestSupport.serverConfig());
    }

    public static ServerConnector.Builder serverBuilder(DatagramSocket socket, QuicConnection.QuicVersion version, Logger logger, SslCertConfig tls) throws Exception {
        char[] password = new char[0];
        return ServerConnector.builder().withSocket(socket).withKeyStore(serverKeys(tls, password), "localhost", password).withLogger(logger).withSupportedVersions(List.of(version));
    }

    public static ServerConnector serverWithRetryClock(DatagramSocket socket, QuicConnection.QuicVersion version, Logger logger) throws Exception {
        return serverWithRetryClock(socket, version, logger, QuicTlsTestSupport.serverConfig());
    }

    public static ServerConnector serverWithRetryClock(DatagramSocket socket, QuicConnection.QuicVersion version, Logger logger, SslCertConfig tls) throws Exception {
        char[] password = new char[0];
        var factory = new TlsServerEngineFactory(serverKeys(tls, password), "localhost", password);
        try {
            return new KwikFixtureServer(socket, List.of(Version.of(version)), factory, KwikFixtureServer.defaultConfig(true), false, false, logger);
        } catch (RuntimeException failure) {
            factory.dispose();
            throw failure;
        }
    }

    public static KeyStore serverKeys(SslCertConfig tls, char[] password) throws Exception {
        var keys = KeyStore.getInstance("PKCS12");
        keys.load(null, null);
        keys.setKeyEntry("localhost", tls.getPrivateKeyDirect(), password, tls.getCertChainDirect());
        return keys;
    }

    public static void closeTestServer(ServerConnector peer) throws InterruptedException, ExecutionException, TimeoutException {
        // Kwik stops waiting for its connection registry on interrupt, then closes the socket and executors.
        var close = new FutureTask<Void>(peer::close, null);
        var worker = new Thread(close, "kwik-test-server-close");
        worker.setDaemon(true);
        worker.start();
        try {
            try {
                close.get(250, TimeUnit.MILLISECONDS);
            } catch (TimeoutException waitingForConnections) {
                worker.interrupt();
                close.get(5, TimeUnit.SECONDS);
            }
        } finally {
            if (!close.isDone())
                worker.interrupt();
        }
    }

    public static void onConnection(NetListen listen, Consumer<QuicChannel> accepted) {
        listen.onAccept(channel -> {
            if (channel instanceof QuicChannel connection)
                accepted.accept(connection);
        });
    }

    public static QuicSoConfig config(QuicConnection.QuicVersion version, boolean server) throws Exception {
        var config = new QuicSoConfig().setQuicVersion(version == QuicConnection.QuicVersion.V1 ? QuicVersion.V1 : QuicVersion.V2).setStreamMode(QuicChannelMode.CHANNEL);
        if (server) {
            config.setTicketPolicy(QuicTicketPolicy.ACCEPT);
        }
        config.setSslConfig(server ? QuicTlsTestSupport.serverConfig() : QuicTlsTestSupport.clientConfig());
        return config;
    }
}
