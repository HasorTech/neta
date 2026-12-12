/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.tls.interop;
import java.net.InetSocketAddress;
import java.security.cert.Certificate;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLSocket;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.*;
import org.eclipse.jetty.server.HttpConnectionFactory;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.SslConnectionFactory;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "tls={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("versions")
public class SslPeerCertificatesInteropTest {
    public static Collection<Object[]> versions() {
        return Arrays.asList(new Object[] { "TLSv1.2" }, new Object[] { "TLSv1.3" });
    }

    private final String     version;
    private final InteropTls tls;

    public SslPeerCertificatesInteropTest(String version) throws Exception {
        this.version = version;
        this.tls = new InteropTls();
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void clientQueriesJettyCertificateOnlyAfterVerifiedHandshake() throws Exception {
        Server server = new Server();
        NetManager manager = new NetManager();

        try {
            SslContextFactory.Server factory = new SslContextFactory.Server();
            factory.setSslContext(tls.serverContext);
            factory.setIncludeProtocols(version);
            ServerConnector listener = new ServerConnector(server, new SslConnectionFactory(factory, "http/1.1"), new HttpConnectionFactory());
            listener.setHost("127.0.0.1");
            listener.setPort(0);
            server.addConnector(listener);
            server.start();
            SslConfig config = tls.netaConfig(false);
            config.setProtocols(new String[] { version });
            config.setPeerHost("localhost");
            config.setEndpointAlgorithm("HTTPS");
            Probe probe = new Probe(config);
            manager.connectSync(new InetSocketAddress("127.0.0.1", listener.getLocalPort()), probe::initialize, TcpProvider.newConfig());
            SslContext context = probe.ready.get(5, TimeUnit.SECONDS);
            assertEquals(version, context.getProtocol());
            assertTrue(probe.beforeHandshake.get(5, TimeUnit.SECONDS));
            assertIsolated(context, tls.trustManager.getAcceptedIssuers());
            assertEquals(0, context.getLocalCertificates().length, "no client certificate was sent");
            context.closeSSL();

            assertFalse(context.isReady());
            assertThrows(SSLPeerUnverifiedException.class, context::getPeerCertificates);
        } finally {
            manager.shutdown();
            server.stop();
            server.join();
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void serverWithoutClientAuthenticationHasNoPeerCertificates() throws Exception {
        checkServer(false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void serverQueriesMutuallyAuthenticatedPeerCertificates() throws Exception {
        checkServer(true);
    }

    private void checkServer(boolean mutual) throws Exception {
        NetManager manager = new NetManager();
        try {
            SslConfig config = tls.netaConfig(true);
            config.setProtocols(new String[] { version });
            config.setClientAuth(mutual ? SslClientAuth.REQUIRE : SslClientAuth.NONE);
            Probe probe = new Probe(config);
            NetListen listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), probe::initialize, TcpProvider.newConfig());
            // The pinned fixture key is usable for client authentication too.
            SSLContext peerTls = mutual ? tls.serverContext : tls.clientContext;

            try (SSLSocket peer = (SSLSocket) peerTls.getSocketFactory().createSocket("localhost", listener.getListenPort())) {
                peer.setSoTimeout(5000);
                SSLParameters parameters = peer.getSSLParameters();
                parameters.setProtocols(new String[] { version });
                parameters.setEndpointIdentificationAlgorithm("HTTPS");
                peer.setSSLParameters(parameters);
                peer.startHandshake();
                SslContext context = probe.ready.get(5, TimeUnit.SECONDS);
                assertEquals(version, peer.getSession().getProtocol());
                assertTrue(probe.beforeHandshake.get(5, TimeUnit.SECONDS));
                Certificate[] local = context.getLocalCertificates();
                assertArrayEquals(peer.getSession().getPeerCertificates(), local);
                assertTrue(local.length > 0);
                local[0] = null;
                assertArrayEquals(peer.getSession().getPeerCertificates(), context.getLocalCertificates());
                config.setCertChainDirect(new java.security.cert.X509Certificate[0]);
                assertArrayEquals(peer.getSession().getPeerCertificates(), context.getLocalCertificates());
                if (mutual) {
                    assertIsolated(context, peer.getSession().getLocalCertificates());
                } else {
                    assertNull(peer.getSession().getLocalCertificates());
                    assertThrows(SSLPeerUnverifiedException.class, context::getPeerCertificates);
                }
                context.closeSSL();

                assertFalse(context.isReady());
                assertThrows(SSLPeerUnverifiedException.class, context::getPeerCertificates);
                assertEquals(0, context.getLocalCertificates().length);
            }
        } finally {
            manager.shutdown();
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void failedClientAuthenticationDoesNotPublishCertificates() throws Exception {
        NetManager manager = new NetManager();
        try {
            SslConfig config = tls.netaConfig(true);
            config.setProtocols(new String[] { version });
            config.setClientAuth(SslClientAuth.REQUIRE);
            Probe probe = new Probe(config);
            NetListen listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), probe::initialize, TcpProvider.newConfig());

            try (SSLSocket peer = (SSLSocket) tls.clientContext.getSocketFactory().createSocket("localhost", listener.getListenPort())) {
                peer.setSoTimeout(5000);
                peer.setEnabledProtocols(new String[] { version });
                try {
                    peer.startHandshake();
                    // TLS 1.3 can report completion locally before the server rejects the empty client chain.
                    peer.getInputStream().read();
                } catch (javax.net.ssl.SSLException expected) {
                    // The authoritative assertion is the Neta handshake failure below.
                }

                assertNotNull(probe.failure.get(5, TimeUnit.SECONDS));
                assertFalse(probe.ready.isDone());
                assertFalse(probe.context.isReady());
                assertThrows(SSLPeerUnverifiedException.class, probe.context::getPeerCertificates);
                assertEquals(0, probe.context.getLocalCertificates().length);
            }
        } finally {
            manager.shutdown();
        }
    }

    private static void assertIsolated(SslContext context, Certificate[] expected) throws Exception {
        Certificate[] first = context.getPeerCertificates();
        assertArrayEquals(expected, first);
        assertTrue(first.length > 0);
        first[0] = null;
        Certificate[] second = context.getPeerCertificates();
        assertNotSame(first, second);
        assertArrayEquals(expected, second);
    }

    private static final class Probe implements ProtoHandler<ByteBuf, ByteBuf> {
        private final    SslConfig                     config;
        private final    CompletableFuture<Boolean>    beforeHandshake = new CompletableFuture<>();
        private final    CompletableFuture<SslContext> ready           = new CompletableFuture<>();
        private final    CompletableFuture<Throwable>  failure         = new CompletableFuture<>();
        private volatile SslContext                    context;

        private Probe(SslConfig config) {
            this.config = config;
        }

        private void initialize(ProtoBuildContext stack) {
            stack.getChannel().subscribe(payload -> payload.getError() != null, SubscribeMode.SYNC, payload -> failure.complete(payload.getError()));
            stack.addLast("tls", new SslDuplex(config) {
                @Override
                public void onInit(String name, int rcvSize, int sndSize, ProtoContext ctx) throws Throwable {
                    super.onInit(name, rcvSize, sndSize, ctx);
                    context = ctx.context(SslContext.class);
                    try {
                        assertFalse(context.isReady());
                        assertThrows(SSLPeerUnverifiedException.class, context::getPeerCertificates);
                        assertEquals(0, context.getLocalCertificates().length);
                        beforeHandshake.complete(true);
                    } catch (Throwable error) {
                        beforeHandshake.completeExceptionally(error);
                        throw error;
                    }
                }
            });
            stack.addLastDecoder("probe", this);
        }

        @Override
        public boolean onEvent(ProtoContext context, SoEvent event) {
            if (event.getData() instanceof SslHandshakeEvent && ((SslHandshakeEvent) event.getData()).isComplete()) {
                ready.complete(((SslHandshakeEvent) event.getData()).context());
            }
            return true;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
            src.skipMessage(src.queueSize());
            return ProtoStatus.Next;
        }
    }
}
