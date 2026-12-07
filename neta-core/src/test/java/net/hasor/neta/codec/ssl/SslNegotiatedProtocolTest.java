/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ssl;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SoEvent;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

@ParameterizedClass(name = "tls={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("protocols")
@Tag("legacy-tls")
public class SslNegotiatedProtocolTest {
    public static Collection<Object[]> protocols() {
        if (Boolean.getBoolean("neta.test.legacyTls")) {
            return Arrays.asList(new Object[] { "TLSv1" }, new Object[] { "TLSv1.1" });
        }
        return Arrays.asList(new Object[] { "TLSv1.2" }, new Object[] { "TLSv1.3" });
    }

    private final String protocol;

    public SslNegotiatedProtocolTest(String protocol) {
        this.protocol = protocol;
    }

    @Test
    public void configuredDefaultDoesNotInventAPreHandshakeResult() throws Throwable {
        try (Pair pair = new Pair(true, true)) {
            assertNull(pair.serverInitial.get(5, TimeUnit.SECONDS));
            assertNull(pair.clientInitial.get(5, TimeUnit.SECONDS));
            assertNull(pair.serverInitialVersion.get(5, TimeUnit.SECONDS));
            assertNull(pair.clientInitialVersion.get(5, TimeUnit.SECONDS));
        }
    }

    @Test
    public void absentAlpnOnEitherPeerDoesNotBecomeTheDefault() throws Throwable {
        for (boolean serverOffers : new boolean[] { false, true }) {
            try (Pair pair = new Pair(serverOffers, !serverOffers)) {
                assertNull(pair.server.getApplicationProtocol());
                assertNull(pair.client.getApplicationProtocol());
                pair.server.getConfig().setDefaultAppProtocol("http/1.1");
                pair.client.getConfig().setDefaultAppProtocol("http/1.1");

                assertNull(pair.server.getApplicationProtocol());
                assertNull(pair.client.getApplicationProtocol());
            }
        }
    }

    @Test
    public void completedNegotiationIsIndependentOfLaterDefaults() throws Throwable {
        try (Pair pair = new Pair(true, true)) {
            assertEquals("h2", pair.server.getApplicationProtocol());
            assertEquals("h2", pair.client.getApplicationProtocol());
            pair.server.getConfig().setDefaultAppProtocol("http/1.1");
            pair.client.getConfig().setDefaultAppProtocol("http/1.1");

            assertEquals("h2", pair.server.getApplicationProtocol());
            assertEquals("h2", pair.client.getApplicationProtocol());
        }
    }

    @Test
    public void negotiatedVersionDoesNotTrackEnabledVersionChanges() throws Throwable {
        try (Pair pair = new Pair(true, true)) {
            assertEquals(protocol, pair.server.getProtocol());
            assertEquals(protocol, pair.client.getProtocol());
            ((SslConfig) pair.server.getConfig()).setProtocols(new String[] { "TLSv1.3", "TLSv1.2" });
            ((SslConfig) pair.client.getConfig()).setProtocols(new String[] { "TLSv1" });

            assertEquals(protocol, pair.server.getProtocol());
            assertEquals(protocol, pair.client.getProtocol());
        }
    }

    private final class Pair implements AutoCloseable {
        private final NetManager                manager              = new NetManager();
        private final CompletableFuture<String> serverInitial        = new CompletableFuture<>();
        private final CompletableFuture<String> clientInitial        = new CompletableFuture<>();
        private final CompletableFuture<String> serverInitialVersion = new CompletableFuture<>();
        private final CompletableFuture<String> clientInitialVersion = new CompletableFuture<>();
        private final SslContext                server;
        private final SslContext                client;

        private Pair(boolean serverOffers, boolean clientOffers) throws Throwable {
            CompletableFuture<SslContext> serverReady = new CompletableFuture<>();
            CompletableFuture<SslContext> clientReady = new CompletableFuture<>();
            VrtSoConfig transport = VrtSoConfig.asDefault();
            transport.setAsynchronous(false);

            try {
                VrtSocketAddress address = new VrtSocketAddress(0, true);
                manager.bind(address, stack(serverOffers, serverInitial, serverReady), transport);
                manager.connectSync(address, stack(clientOffers, clientInitial, clientReady), transport);

                server = serverReady.get(5, TimeUnit.SECONDS);
                client = clientReady.get(5, TimeUnit.SECONDS);
            } catch (Throwable error) {
                close();
                throw error;
            }
        }

        private ProtoInitializer stack(boolean offers, CompletableFuture<String> initial, CompletableFuture<SslContext> ready) {
            SslConfig config = SoSslUtils.sslConfig(protocol);
            config.setAppProtocol(offers ? new String[] { "h2", "http/1.1" } : new String[0]);
            config.setDefaultAppProtocol("h2");
            if (!offers) {
                // An empty local list alone still permits the server's default selector.
                config.setAppProtocolSelector((channel, peerProtocols) -> "");
            }
            return stack -> stack.addLast("ssl", new SslDuplex(config) {
                @Override
                public void onInit(String name, int rcvSize, int sndSize, ProtoContext context) throws Throwable {
                    super.onInit(name, rcvSize, sndSize, context);
                    initial.complete(context.context(SslContext.class).getApplicationProtocol());

                    CompletableFuture<String> version = initial == serverInitial ? serverInitialVersion : clientInitialVersion;
                    version.complete(context.context(SslContext.class).getProtocol());
                }

                @Override
                public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) throws Throwable {
                    if (event.getData() instanceof SslHandshakeEvent && ((SslHandshakeEvent) event.getData()).phase() == SslHandshakePhaseEnum.COMPLETE) {
                        ready.complete(context.context(SslContext.class));
                    }
                    return super.onEvent(context, event, isRcv);
                }
            });
        }

        @Override
        public void close() throws java.io.IOException {
            manager.shutdown();
        }
    }
}
