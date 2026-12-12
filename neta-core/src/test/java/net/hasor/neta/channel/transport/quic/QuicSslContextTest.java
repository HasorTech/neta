/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLPeerUnverifiedException;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.routing.ProtoRoutingDataSelector;
import net.hasor.neta.channel.transport.quic.tls.QuicTlsEngine;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.ssl.SslCertConfig;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class QuicSslContextTest {
    @Test
    @Timeout(15)
    public void alpnSelectorSeesConnectionContextOnEveryChannel() throws Exception {
        NetManager manager = new NetManager();
        try {
            QuicSoConfig serverConfig = new QuicSoConfig().setTicketPolicy(QuicTicketPolicy.REJECT).setTpInitialDatagramFrameMaxData(1200);
            serverConfig.setSslConfig(QuicTlsTestSupport.serverConfig());
            QuicSoConfig clientConfig = new QuicSoConfig().setTpInitialDatagramFrameMaxData(1200);
            clientConfig.setSslConfig(QuicTlsTestSupport.clientConfig());
            CompletableFuture<SslContext> selected = new CompletableFuture<>();
            ProtoRoutingDataSelector<Object, Object> selector = (ctx, rcv, snd) -> {
                SslContext ssl = ctx.context(SslContext.class);
                selected.complete(ssl);
                return ssl == null ? null : ssl.getApplicationProtocol();
            };
            ProtoInitializer server = ctx -> ProtoHelper.typed(Object.class, Object.class).nextRouteAsStatic("alpn", selector, routes -> routes.branchByInitializer("neta-quic-test", branch -> {
            })).build().config(ctx);
            NetListen listener = manager.bind(new InetSocketAddress("127.0.0.1", AbstractSoTest.safePort()), server, serverConfig);
            QuicChannel client = (QuicChannel) manager.connectAsync(new InetSocketAddress("127.0.0.1", listener.getListenPort()), ctx -> {
            }, clientConfig).get(5, TimeUnit.SECONDS);

            SslContext negotiated = selected.get(5, TimeUnit.SECONDS);
            assertNotNull(negotiated);
            assertEquals("neta-quic-test", negotiated.getApplicationProtocol());
            assertSame(((QuicChannel) negotiated.getChannel()).getSslContext(), negotiated);
            SslContext ssl = client.getSslContext();
            assertNotNull(ssl);
            assertSame(ssl, client.findProtoContext(SslContext.class));
            assertSame(ssl, client.newBidiStreamAsync().get(5, TimeUnit.SECONDS).findProtoContext(SslContext.class));
            assertSame(ssl, client.openDatagramChannel().get(5, TimeUnit.SECONDS).findProtoContext(SslContext.class));
        } finally {
            manager.shutdown();
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void actualHandshakePublishesOnlyTheChainSentOnTheWire() throws Exception {
        NetManager manager = new NetManager();
        try {
            SslCertConfig certificates = QuicTlsTestSupport.serverConfig();
            QuicSoConfig config = new QuicSoConfig().setTicketPolicy(QuicTicketPolicy.REJECT);
            config.setSslConfig(certificates);
            CompletableFuture<SslContext> accepted = new CompletableFuture<>();
            NetListen listener = manager.bind(new InetSocketAddress("127.0.0.1", AbstractSoTest.safePort()), ctx -> {
            }, config);
            listener.onAccept(channel -> {
                if (channel instanceof QuicChannel connection) {
                    accepted.complete(connection.getSslContext());
                }
            });
            QuicSoConfig clientConfig = new QuicSoConfig();
            clientConfig.setSslConfig(QuicTlsTestSupport.clientConfig());
            QuicChannel client = (QuicChannel) manager.connectAsync(new InetSocketAddress("127.0.0.1", listener.getListenPort()), ctx -> {
            }, clientConfig).get(5, TimeUnit.SECONDS);
            SslContext server = accepted.get(5, TimeUnit.SECONDS);
            Certificate[] peer = client.getSslContext().getPeerCertificates();
            assertTrue(peer.length > 0);
            assertArrayEquals(peer, server.getLocalCertificates());
            assertEquals(0, client.getSslContext().getLocalCertificates().length, "configured client keys were not sent");
            server.getConfig().setCertChainDirect(new java.security.cert.X509Certificate[0]);
            Certificate[] queried = server.getLocalCertificates();
            queried[0] = null;
            assertArrayEquals(peer, server.getLocalCertificates());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    public void missingNegotiationCannotBeReplacedByDefault() throws Exception {
        check(null, null);
    }

    @Test
    public void emptyNegotiationIsNotAnApplicationProtocol() throws Exception {
        check("", null);
    }

    @Test
    public void negotiatedValueSurvivesConfigurationMutation() throws Exception {
        check("h3", "h3");
    }

    private void check(String negotiated, String expected) throws Exception {
        NetManager manager = new NetManager();
        try {
            VrtSocketAddress address = new VrtSocketAddress(0, true);
            VrtSoConfig transport = VrtSoConfig.asDefault();
            transport.setAsynchronous(false);
            manager.bind(address, context -> {
            }, transport);
            NetChannel channel = manager.connectSync(address, context -> {
            }, transport);
            SslCertConfig config = new SslCertConfig();
            config.setAppProtocol(new String[] { "h3", "other" });
            config.setDefaultAppProtocol("other");
            QuicSslContext context = new QuicSslContext(channel, config, true, channel.getRemoteAddr(), metadata(negotiated, null, null));
            assertEquals(expected, context.getApplicationProtocol());
            assertEquals("TLSv1.3", context.getProtocol());
            config.setDefaultAppProtocol("h3");
            assertEquals(expected, context.getApplicationProtocol());
            context.closeSSL();

            assertFalse(context.isReady());
            assertEquals("TLSv1.3", context.getProtocol());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    public void peerCertificateArrayIsIsolatedFromSourceAndCaller() throws Exception {
        X509Certificate[] chain;
        try (InputStream input = getClass().getResourceAsStream("/ssl/ca/server.crt")) {
            chain = SslUtils.toX509Certificates(input);
        }
        Certificate leaf = chain[0];
        QuicSslContext context = new QuicSslContext(null, new SslCertConfig(), true, null, metadata("h3", chain, null));
        chain[0] = null;
        assertEquals(leaf, context.getPeerCertificates()[0]);
        Certificate[] queried = context.getPeerCertificates();
        queried[0] = null;
        assertEquals(leaf, context.getPeerCertificates()[0]);
        context.closeSSL();
        assertThrows(SSLPeerUnverifiedException.class, context::getPeerCertificates);
        context.openSSL();
        assertEquals(leaf, context.getPeerCertificates()[0]);
    }

    @Test
    public void absentPeerCertificatesNeverFallBackToLocalConfiguration() throws Exception {
        SslCertConfig config = new SslCertConfig();
        try (InputStream input = getClass().getResourceAsStream("/ssl/ca/server.crt")) {
            config.setCertChainDirect(SslUtils.toX509Certificates(input));
        }
        for (X509Certificate[] chain : new X509Certificate[][] { null, new X509Certificate[0] }) {
            QuicSslContext context = new QuicSslContext(null, config, false, null, metadata("h3", chain, null));
            assertTrue(context.isReady());
            assertThrows(SSLPeerUnverifiedException.class, context::getPeerCertificates);
            assertEquals(0, context.getLocalCertificates().length);
        }
    }

    @Test
    public void localCertificateArrayIsIsolatedAndDoesNotTrackConfiguration() throws Exception {
        X509Certificate[] chain;
        try (InputStream input = getClass().getResourceAsStream("/ssl/ca/server.crt")) {
            chain = SslUtils.toX509Certificates(input);
        }
        Certificate leaf = chain[0];
        SslCertConfig config = new SslCertConfig();
        QuicSslContext context = new QuicSslContext(null, config, false, null, metadata("h3", null, chain));
        chain[0] = null;
        assertEquals(leaf, context.getLocalCertificates()[0]);
        Certificate[] queried = context.getLocalCertificates();
        queried[0] = null;
        config.setCertChainDirect(new java.security.cert.X509Certificate[0]);
        assertEquals(leaf, context.getLocalCertificates()[0]);
        context.closeSSL();
        assertEquals(0, context.getLocalCertificates().length);
        context.openSSL();
        assertEquals(leaf, context.getLocalCertificates()[0]);
    }

    private static QuicTlsEngine metadata(String alpn, X509Certificate[] peer, X509Certificate[] local) throws Exception {
        return new QuicTlsEngine(null, QuicTlsTestSupport.localParameters(null), null, false, null, QuicVersion.V1, 0, null) {
            @Override
            public String getNegotiatedAlpn() {
                return alpn;
            }

            @Override
            public X509Certificate[] getPeerCertChain() {
                return peer;
            }

            @Override
            public X509Certificate[] getLocalCertChain() {
                return local;
            }
        };
    }
}
