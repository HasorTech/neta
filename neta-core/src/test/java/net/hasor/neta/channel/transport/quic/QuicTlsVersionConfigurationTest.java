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
import net.hasor.neta.channel.AbstractSoTest;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.codec.ssl.SslProtocol;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class QuicTlsVersionConfigurationTest extends AbstractSoTest {
    @Test
    void rejectsTls12OnlyOnBothEndpoints() throws Throwable {
        try (NetManager neta = new NetManager(globalConf())) {
            var address = new InetSocketAddress("127.0.0.1", safePort());
            var invalidServer = config(true, SslProtocol.TLS_v1_2);
            var invalidClient = config(false, SslProtocol.TLS_v1_2);
            IOException bindFailure = assertThrows(IOException.class, () -> neta.bind(address, ctx -> {
            }, invalidServer));
            assertTrue(bindFailure.getMessage().contains("QUIC requires TLSv1.3"), bindFailure::toString);

            var listener = neta.bind(address, ctx -> {
            }, config(true, SslProtocol.TLS_v1_3));
            IOException connectFailure = assertThrows(IOException.class, () -> neta.connectSync(listener.getLocalAddr(), ctx -> {
            }, invalidClient));
            assertTrue(connectFailure.getMessage().contains("QUIC requires TLSv1.3"), connectFailure::toString);
        }
    }

    @Test
    void onlyNegotiatesTls13WhenTheConfiguredListAlsoContainsTls12() throws Throwable {
        try (NetManager neta = new NetManager(globalConf())) {
            var address = new InetSocketAddress("127.0.0.1", safePort());
            var listener = neta.bind(address, ctx -> {
            }, config(true, SslProtocol.TLS_v1_3));
            var connection = (QuicChannel) neta.connectSync(listener.getLocalAddr(), ctx -> {
            }, config(false, SslProtocol.TLS_v1_2, SslProtocol.TLS_v1_3));
            assertEquals(SslProtocol.TLS_v1_3, connection.getSslContext().getProtocol());
        }
    }

    private static QuicSoConfig config(boolean server, String... protocols) throws Exception {
        var ssl = server ? QuicTlsTestSupport.serverConfig() : QuicTlsTestSupport.clientConfig();
        ssl.setProtocols(protocols);

        var config = QuicProvider.newConfig();
        config.setSslConfig(ssl);
        if (server) {
            config.setTicketPolicy(QuicTicketPolicy.REJECT);
        }
        return config;
    }
}
