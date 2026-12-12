/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.ssl.SslHandshakeEvent;
import net.hasor.neta.codec.ssl.SslHandshakePhaseEnum;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

class QuicCipherConfigurationTest extends AbstractSoTest {
    @ParameterizedTest
    @ValueSource(strings = { "TLS_AES_128_GCM_SHA256", "TLS_CHACHA20_POLY1305_SHA256" })
    void observesTheSelectedCipherInBothHandshakeEvents(String cipher) throws Throwable {
        QuicSoConfig server = serverConfig(cipher);
        QuicSoConfig client = clientConfig(cipher);
        var serverResult = new CompletableFuture<SslHandshakeEvent>();
        var clientResult = new CompletableFuture<SslHandshakeEvent>();
        var serverEvents = new AtomicInteger();
        var clientEvents = new AtomicInteger();

        try (NetManager neta = new NetManager(globalConf())) {
            var listener = neta.bind(new InetSocketAddress("127.0.0.1", safePort()), observeHandshake(serverResult, serverEvents), server);
            var connection = (QuicChannel) neta.connectSync(listener.getLocalAddr(), observeHandshake(clientResult, clientEvents), client);

            var clientComplete = clientResult.get(5, TimeUnit.SECONDS);
            var serverComplete = serverResult.get(5, TimeUnit.SECONDS);
            assertSame(connection.getSslContext(), clientComplete.context());
            assertHandshake(clientComplete, cipher);
            assertHandshake(serverComplete, cipher);
            assertEquals(1, clientEvents.get());
            assertEquals(1, serverEvents.get());
        }
    }

    @Test
    void rejectsPeersWithNoSharedCipher() throws Throwable {
        try (NetManager neta = new NetManager(globalConf())) {
            var listener = neta.bind(new InetSocketAddress("127.0.0.1", safePort()), ctx -> {
            }, serverConfig("TLS_CHACHA20_POLY1305_SHA256"));
            IOException rejected = assertThrows(IOException.class, () -> neta.connectSync(listener.getLocalAddr(), ctx -> {
            }, clientConfig("TLS_AES_128_GCM_SHA256")));
            assertTrue(rejected.getMessage().contains("handshake_failure"), rejected::toString);
        }
    }

    private static ProtoInitializer observeHandshake(CompletableFuture<SslHandshakeEvent> result, AtomicInteger events) {
        return ctx -> ctx.addLastDecoder("handshake", new ProtoHandler<ByteBuf, ByteBuf>() {
            @Override
            public boolean onEvent(ProtoContext context, SoEvent event) {
                if (event.getData() instanceof SslHandshakeEvent handshake) {
                    events.incrementAndGet();
                    result.complete(handshake);
                }
                return true;
            }

            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                return ProtoStatus.Next;
            }
        });
    }

    private static void assertHandshake(SslHandshakeEvent event, String cipher) {
        assertEquals(SslHandshakePhaseEnum.COMPLETE, event.getPhase());
        assertTrue(event.isInitial());
        assertEquals(cipher, event.context().getCipherSuite());
    }

    private static QuicSoConfig serverConfig(String cipher) throws Exception {
        var ssl = QuicTlsTestSupport.serverConfig();
        ssl.setAppProtocol(new String[] { "neta-cipher-test" });
        ssl.setCiphers(new String[] { cipher });
        var config = QuicProvider.newConfig();
        config.setSslConfig(ssl);
        config.setTicketPolicy(QuicTicketPolicy.REJECT);
        return config;
    }

    private static QuicSoConfig clientConfig(String cipher) throws Exception {
        var ssl = QuicTlsTestSupport.clientConfig();
        ssl.setAppProtocol(new String[] { "neta-cipher-test" });
        ssl.setCiphers(new String[] { cipher });
        var config = QuicProvider.newConfig();
        config.setSslConfig(ssl);
        return config;
    }
}
