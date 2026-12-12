/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.tls;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HexFormat;
import net.hasor.neta.channel.transport.quic.*;
import net.hasor.neta.channel.transport.quic.parameter.QuicLocalTransportParameters;
import net.hasor.neta.channel.transport.quic.parameter.QuicTransportParameterReader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static net.hasor.neta.channel.transport.quic.parameter.QuicTransportParameterIds.*;
import static org.junit.jupiter.api.Assertions.*;

class QuicResumptionSecretsTest {
    @Test
    void rfc8448ResumptionTicketAndBinder() throws Exception {
        byte[] master = hex("7df235f2031d2a051287d02b0241b0bfdaf86cc856231f2d5aba46c434ec196c");
        byte[] psk = QuicResumptionSecrets.ticketPsk(master, hex("0000"));
        assertArrayEquals(hex("4ecd0eb6ec3b4d87f5d6028f922ca4c5851a277fd41311c9e62d2c9492e1c4f3"), psk);
        byte[] transcript = hex("63224b2e4573f2d3454ca84b9d009a04f6be9e05711a8396473aefa01e924a14");
        assertArrayEquals(hex("3add4fb2d8fdf822a0ca3cf7678ef5e88dae990141c5924d57bb6fa31b9e5f9d"), QuicResumptionSecrets.binder(psk, transcript));
        byte[] completeHelloHash = hex("08ad0fa05d7c7233b1775ba2ff9f4c5b8b59276b7f227f13a976245f5d960913");
        assertArrayEquals(hex("3fbbe6a60deb66c30a32795aba0eff7eaa10105586e7be5c09678d63b6caab62"), QuicResumptionSecrets.clientEarlyTraffic(psk, completeHelloHash));
        transcript[0] ^= 1;
        assertFalse(java.security.MessageDigest.isEqual(hex("3add4fb2d8fdf822a0ca3cf7678ef5e88dae990141c5924d57bb6fa31b9e5f9d"), QuicResumptionSecrets.binder(psk, transcript)));
    }

    @ParameterizedTest
    @ValueSource(ints = { PARAM_MAX_UDP_PAYLOAD_SIZE, PARAM_INITIAL_MAX_DATA, PARAM_INITIAL_MAX_STREAM_DATA_BIDI_LOCAL, PARAM_INITIAL_MAX_STREAM_DATA_BIDI_REMOTE, PARAM_INITIAL_MAX_STREAM_DATA_UNI, PARAM_INITIAL_MAX_STREAMS_BIDI, PARAM_INITIAL_MAX_STREAMS_UNI, PARAM_ACTIVE_CONNECTION_ID_LIMIT, PARAM_MAX_DATAGRAM_FRAME_SIZE })
    void serverCanHonorRememberedLimitsWhenUnchangedOrIncreased(int limit) {
        var remembered = new java.util.HashMap<>(QuicTransportParameterReader.rememberForEarlyData(new byte[0]));
        remembered.put(limit, 1400L);
        var current = new java.util.HashMap<>(remembered);
        assertTrue(QuicTransportParameterReader.permitsRememberedLimits(remembered, current));
        current.put(limit, 1399L);
        assertFalse(QuicTransportParameterReader.permitsRememberedLimits(remembered, current));
        current.put(limit, 1401L);
        assertTrue(QuicTransportParameterReader.permitsRememberedLimits(remembered, current));
        current.remove(limit);
        assertFalse(QuicTransportParameterReader.permitsRememberedLimits(remembered, current));
    }

    @Test
    void bothPeersDeriveResumptionSecretFromClientFinishedAndDestroyIt() throws Exception {
        QuicTlsEngine client = QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), new QuicSoConfig(), null, true, "localhost");
        QuicTlsEngine server = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig(), null);
        assertTrue(server.processClientHello(client.generateClientHello()));
        assertTrue(client.processServerHello(server.getServerHelloBytes()));
        assertTrue(client.processServerHandshakeMessages(server.getHandshakeBytes()));
        assertThrows(IllegalStateException.class, () -> server.deriveTicketPsk(new byte[] { 1 }));
        server.verifyClientFinished(client.clientHandshakeFlight());
        byte[] nonce = { 1, 2, 3 };
        byte[] clientPsk = client.deriveTicketPsk(nonce);
        assertArrayEquals(clientPsk, server.deriveTicketPsk(nonce));
        assertFalse(java.security.MessageDigest.isEqual(clientPsk, client.deriveTicketPsk(new byte[] { 1, 2, 4 })));
        client.discardHandshakeKeys();
        server.discardHandshakeKeys();
        assertArrayEquals(clientPsk, server.deriveTicketPsk(nonce));
        client.destroyResumptionSecret();
        server.destroyResumptionSecret();
        assertThrows(IllegalStateException.class, () -> client.deriveTicketPsk(nonce));
        assertThrows(IllegalStateException.class, () -> server.deriveTicketPsk(nonce));
    }

    @Test
    void serverDestroysResumptionMasterAfterIssuingTicket() throws Exception {
        QuicTlsEngine client = QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), new QuicSoConfig(), null, true, "localhost");
        QuicTlsEngine server = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig(), null);
        try (QuicResumptionCache cache = new QuicResumptionCache(4)) {
            server.setServerResumptionCache(cache);
            assertTrue(server.processClientHello(client.generateClientHello()));
            assertTrue(client.processServerHello(server.getServerHelloBytes()));
            assertTrue(client.processServerHandshakeMessages(server.getHandshakeBytes()));
            server.verifyClientFinished(client.clientHandshakeFlight());
            assertNotNull(server.issueNewSessionTicket(server.decideNewSessionTicket()));
            assertEquals(1, cache.size());
            assertThrows(IllegalStateException.class, () -> server.deriveTicketPsk(new byte[] { 1 }));
            assertNull(server.issueNewSessionTicket(server.decideNewSessionTicket()));
        } finally {
            client.destroyResumptionSecret();
            server.destroyResumptionSecret();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void explicitDecisionControlsTicketEarlyData(boolean allowEarlyData) throws Exception {
        QuicTlsEngine client = QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), new QuicSoConfig(), null, true, "localhost");
        QuicTlsEngine server = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig(), null);
        QuicTicketPolicy policy = allowEarlyData ? QuicTicketPolicy.ACCEPT : QuicTicketPolicy.REJECT;
        try (var cache = new QuicResumptionCache(4)) {
            server.setServerResumptionCache(cache);
            QuicTlsTestSupport.configureTicketPolicy(server, policy, null);
            assertTrue(server.processClientHello(client.generateClientHello()));
            assertTrue(client.processServerHello(server.getServerHelloBytes()));
            assertTrue(client.processServerHandshakeMessages(server.getHandshakeBytes()));
            server.verifyClientFinished(client.clientHandshakeFlight());
            byte[] ticket = server.issueNewSessionTicket(server.decideNewSessionTicket());
            assertNotNull(ticket);
            assertEquals(allowEarlyData, QuicTlsSessionTicket.validateNewSessionTicket(Arrays.copyOfRange(ticket, 4, ticket.length)));
            assertEquals(1, cache.size());
        } finally {
            client.destroyResumptionSecret();
            server.destroyResumptionSecret();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void remembersTransportLimitsOnlyWithEarlyDataTicket(boolean permitsEarlyData) throws Exception {
        int port = permitsEarlyData ? 19389 : 19390;
        var clientConfig = QuicTlsTestSupport.clientConfig();
        var serverConfig = new QuicSoConfig().setTpInitialFrameMaxData(471).setTpInitialDatagramFrameMaxData(1200);
        QuicTlsEngine client = QuicTlsTestSupport.engine(clientConfig, new QuicSoConfig(), null, true, "localhost");
        QuicTlsEngine server = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), serverConfig, null);
        try {
            assertTrue(server.processClientHello(client.generateClientHello()));
            assertTrue(client.processServerHello(server.getServerHelloBytes()));
            assertTrue(client.processServerHandshakeMessages(server.getHandshakeBytes()));

            byte[] exported = client.getPeerTransportParams();
            QuicTransportParameterReader reader = new QuicTransportParameterReader(exported, true);
            while (reader.hasNext()) {
                reader.next();
                if (reader.getType() == PARAM_INITIAL_MAX_DATA) {
                    exported[reader.getValueStart() + reader.getValueLength() - 1] ^= 1;
                }
            }
            int extensionsLength = permitsEarlyData ? 8 : 0;
            ByteBuffer body = ByteBuffer.allocate(14 + extensionsLength);
            body.putInt(60).putInt(0).put((byte) 0).putShort((short) 1).put((byte) 1).putShort((short) extensionsLength);
            if (permitsEarlyData) {
                body.putShort((short) 42).putShort((short) 4).putInt(-1);
            }
            client.acceptNewSessionTicket(body.array(), port);

            try (var session = QuicResumptionCache.CLIENT.takeClient(QuicVersion.V1.getVersion(), clientConfig, "localhost", port, clientConfig.getAppProtocol())) {
                assertNotNull(session);
                var parameters = session.earlyDataParameters;
                if (permitsEarlyData) {
                    assertNotNull(parameters);
                    assertEquals(471L, parameters.get(PARAM_INITIAL_MAX_DATA));
                    assertEquals(1200L, parameters.get(PARAM_MAX_DATAGRAM_FRAME_SIZE));
                    assertEquals(QuicLocalTransportParameters.ACTIVE_CONNECTION_ID_LIMIT, parameters.get(PARAM_ACTIVE_CONNECTION_ID_LIMIT));
                    assertEquals(2L, QuicTransportParameterReader.rememberForEarlyData(new byte[0]).get(PARAM_ACTIVE_CONNECTION_ID_LIMIT));
                    assertFalse(parameters.containsKey(PARAM_MAX_ACK_DELAY));
                    assertFalse(parameters.containsKey(PARAM_ACK_DELAY_EXPONENT));
                    assertFalse(parameters.containsKey(PARAM_INITIAL_SOURCE_CID));
                    assertFalse(parameters.containsKey(PARAM_STATELESS_RESET_TOKEN));
                    assertThrows(UnsupportedOperationException.class, () -> parameters.put(PARAM_INITIAL_MAX_DATA, 0L));
                } else {
                    assertNull(parameters);
                }
            }
        } finally {
            client.destroyResumptionSecret();
            server.destroyResumptionSecret();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void compatibleNegotiationIssuesTicketForTheNegotiatedVersion(boolean startWithV2) throws Exception {
        QuicVersion first = startWithV2 ? QuicVersion.V2 : QuicVersion.V1;
        QuicVersion negotiated = startWithV2 ? QuicVersion.V1 : QuicVersion.V2;
        int port = startWithV2 ? 19387 : 19388;
        var clientConfig = QuicTlsTestSupport.clientConfig();
        var serverConfig = QuicTlsTestSupport.serverConfig();
        QuicTlsEngine client = QuicTlsTestSupport.engine(clientConfig, new QuicSoConfig().setQuicVersion(first), null, true, "localhost", first);
        QuicTlsEngine server = QuicTlsTestSupport.engine(serverConfig, new QuicSoConfig().setQuicVersion(negotiated), null, false, "localhost", first);
        byte[] identity = null;
        try (QuicResumptionCache cache = new QuicResumptionCache(4)) {
            server.setServerResumptionCache(cache);
            server.setResumptionLocalPort(port);
            assertTrue(server.processClientHello(client.generateClientHello()));
            assertSame(negotiated, server.negotiatedVersion());
            client.selectClientVersion(negotiated);
            assertTrue(client.processServerHello(server.getServerHelloBytes()));
            assertTrue(client.processServerHandshakeMessages(server.getHandshakeBytes()));
            server.verifyClientFinished(client.clientHandshakeFlight());

            byte[] ticket = server.issueNewSessionTicket(server.decideNewSessionTicket());
            assertNotNull(ticket);
            byte[] ticketBody = Arrays.copyOfRange(ticket, 4, ticket.length);
            ByteBuffer fields = ByteBuffer.wrap(ticketBody);
            fields.position(8);
            int nonceLength = Byte.toUnsignedInt(fields.get());
            fields.position(fields.position() + nonceLength);
            identity = new byte[Short.toUnsignedInt(fields.getShort())];
            fields.get(identity);
            client.acceptNewSessionTicket(ticketBody, port);

            assertNull(cache.find(first.getVersion(), identity));
            assertNull(QuicResumptionCache.CLIENT.takeClient(first.getVersion(), clientConfig, "localhost", port, clientConfig.getAppProtocol()));
            try (var issued = cache.find(negotiated.getVersion(), identity)) {
                assertNotNull(issued);
                assertArrayEquals(issued.psk(), client.deriveTicketPsk(Arrays.copyOfRange(ticketBody, 9, 9 + nonceLength)));
            }

            QuicTlsEngine resumedClient = QuicTlsTestSupport.engine(clientConfig, new QuicSoConfig().setQuicVersion(negotiated), null, true, "localhost", negotiated);
            QuicTlsEngine resumedServer = QuicTlsTestSupport.engine(serverConfig, new QuicSoConfig().setQuicVersion(first), null, false, "localhost", negotiated);
            resumedClient.setResumptionPeerPort(port);
            resumedServer.setResumptionLocalPort(port);
            resumedServer.setServerResumptionCache(cache);
            try {
                assertTrue(resumedServer.processClientHello(resumedClient.generateClientHello()));
                assertSame(first, resumedServer.negotiatedVersion());
                assertTrue(resumedServer.isSessionResumed());
                resumedClient.selectClientVersion(first);
                assertTrue(resumedClient.processServerHello(resumedServer.getServerHelloBytes()));
                assertTrue(resumedClient.processServerHandshakeMessages(resumedServer.getHandshakeBytes()));
                resumedServer.verifyClientFinished(resumedClient.clientHandshakeFlight());
                assertTrue(resumedClient.isSessionResumed());
            } finally {
                resumedClient.destroyResumptionSecret();
                resumedServer.destroyResumptionSecret();
            }
        } finally {
            try (var ignored = QuicResumptionCache.CLIENT.takeClient(negotiated.getVersion(), clientConfig, "localhost", port, clientConfig.getAppProtocol())) {
                client.destroyResumptionSecret();
                server.destroyResumptionSecret();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "accept", "settings", "transport", "stale", "chacha", "cipher-changed" })
    void serverNegotiatesEarlyReadKeysOnlyForCompatibleFirstTicket(String scenario) throws Exception {
        var clientSsl = QuicTlsTestSupport.clientConfig();
        var serverSsl = QuicTlsTestSupport.serverConfig();
        clientSsl.setAppProtocol(new String[] { "h3" });
        serverSsl.setAppProtocol(new String[] { "h3" });
        boolean chachaTicket = "chacha".equals(scenario) || "cipher-changed".equals(scenario);
        if (chachaTicket) {
            serverSsl.setCiphers(new String[] { "TLS_CHACHA20_POLY1305_SHA256" });
        }
        var config = new QuicSoConfig().setTpInitialFrameMaxData(2048);
        var clock = new java.util.concurrent.atomic.AtomicLong();
        var state = new byte[] { 1 };
        var policy = QuicTlsTestSupport.withEarlyDataState(() -> state);
        int port = 19400;
        try (var cache = new QuicResumptionCache(2, clock::get)) {
            var client = QuicTlsTestSupport.engine(clientSsl, config, null, true, "localhost");
            var server = QuicTlsTestSupport.engine(serverSsl, config, null);
            server.setServerResumptionCache(cache);
            server.setResumptionLocalPort(port);
            QuicTlsTestSupport.configureTicketPolicy(server, policy, null);
            assertTrue(server.processClientHello(client.generateClientHello()));
            assertTrue(client.processServerHello(server.getServerHelloBytes()));
            assertTrue(client.processServerHandshakeMessages(server.getHandshakeBytes()));
            server.verifyClientFinished(client.clientHandshakeFlight());
            byte[] ticket = server.issueNewSessionTicket(server.decideNewSessionTicket());
            byte[] body = Arrays.copyOfRange(ticket, 4, ticket.length);
            assertTrue(QuicTlsSessionTicket.validateNewSessionTicket(body));
            client.acceptNewSessionTicket(body, port);
            client.destroyResumptionSecret();

            var resumedClient = QuicTlsTestSupport.engine(clientSsl, config, null, true, "localhost");
            resumedClient.setResumptionPeerPort(port);
            QuicTlsTestSupport.offerEarlyData(resumedClient, QuicEarlyData.bidirectional(new byte[] { 1 }));
            byte[] hello = resumedClient.generateClientHello();
            byte[][] clientKeys = resumedClient.clientEarlyWriteKeys(hello);
            assertNotNull(clientKeys, "the request must carry an early_data offer");
            assertEquals(chachaTicket ? 32 : 16, clientKeys[0].length);
            if ("cipher-changed".equals(scenario)) {
                serverSsl.setCiphers(new String[] { "TLS_AES_128_GCM_SHA256" });
            }
            var resumedServer = QuicTlsTestSupport.engine(serverSsl, "transport".equals(scenario) ? new QuicSoConfig().setTpInitialFrameMaxData(2047) : config, null);
            resumedServer.setServerResumptionCache(cache);
            resumedServer.setResumptionLocalPort(port);
            if ("settings".equals(scenario)) {
                state[0] = 2;
            }
            QuicTlsTestSupport.configureTicketPolicy(resumedServer, policy, null);
            if ("stale".equals(scenario)) {
                clock.set(java.util.concurrent.TimeUnit.SECONDS.toNanos(30));
            }
            assertTrue(resumedServer.processClientHello(hello));
            assertTrue(resumedServer.isSessionResumed());
            byte[][] keys = resumedServer.earlyReadKeys();
            assertEquals("accept".equals(scenario) || "chacha".equals(scenario), keys != null);
            if (keys != null) {
                assertArrayEquals(clientKeys, keys);
            }
            for (byte[] key : clientKeys) {
                Arrays.fill(key, (byte) 0);
            }
            // A second connection receiving the same authenticated ClientHello cannot reclaim its ticket.
            var repeat = QuicTlsTestSupport.engine(serverSsl, config, null);
            repeat.setServerResumptionCache(cache);
            repeat.setResumptionLocalPort(port);
            QuicTlsTestSupport.configureTicketPolicy(repeat, policy, null);
            assertTrue(repeat.processClientHello(hello));
            assertFalse(repeat.isSessionResumed());
            assertNull(repeat.earlyReadKeys());
            repeat.discardHandshakeKeys();
            repeat.destroyResumptionSecret();
            resumedServer.discardHandshakeKeys();
            assertSame(keys, resumedServer.earlyReadKeys());
            resumedServer.discardEarlyReadKeys();
            if (keys != null) {
                for (byte[] key : keys) {
                    assertArrayEquals(new byte[key.length], key);
                }
            }
            resumedServer.destroyResumptionSecret();
            resumedClient.destroyResumptionSecret();
        }
    }

    @Test
    void expiredTicketStopsHandshakeBeforeRetryingClientHello() throws Exception {
        var config = QuicTlsTestSupport.clientConfig();
        var client = QuicTlsTestSupport.engine(config, new QuicSoConfig(), null, true, "localhost");
        client.setResumptionPeerPort(19384);
        byte[] identity = { 19, 38, 4 };
        QuicResumptionCache.CLIENT.put(QuicVersion.VERSION_1, identity, new byte[32], 1, 0, config, "localhost", 19384, "neta-quic-test", QuicTlsTestSupport.certificate(), null);
        client.generateClientHello();
        Thread.sleep(1100);
        byte[] retry = hex("020000340303cf21ad74e59a6111be1d8c021e65b891c2a211167abb8c5e079e09e2c8a8339c00130100000c002b00020304003300020017");
        assertEquals(40, QuicTlsAlertException.forHandshakeFailure(assertThrows(QuicTlsAlertException.class, () -> client.processServerHello(retry))));
        assertNull(client.takeRetryClientHello());
    }

    @Test
    void retryUpdatesTicketAgeAndBinder() throws Exception {
        var config = QuicTlsTestSupport.clientConfig();
        var client = QuicTlsTestSupport.engine(config, new QuicSoConfig(), null, true, "localhost");
        client.setResumptionPeerPort(19385);
        byte[] identity = { 19, 38, 5 };
        QuicResumptionCache.CLIENT.put(QuicVersion.VERSION_1, identity, new byte[32], 10, 0, config, "localhost", 19385, "neta-quic-test", QuicTlsTestSupport.certificate(), null);
        byte[] first = client.generateClientHello();
        long firstAge = Integer.toUnsignedLong(java.nio.ByteBuffer.wrap(first).getInt(first.length - 39));
        Thread.sleep(100);
        byte[] retry = hex("020000340303cf21ad74e59a6111be1d8c021e65b891c2a211167abb8c5e079e09e2c8a8339c00130100000c002b00020304003300020017");
        assertTrue(client.processServerHello(retry));
        byte[] second = client.takeRetryClientHello();
        long secondAge = Integer.toUnsignedLong(java.nio.ByteBuffer.wrap(second).getInt(second.length - 39));
        assertTrue(secondAge > firstAge);
        assertFalse(java.security.MessageDigest.isEqual(java.util.Arrays.copyOfRange(first, first.length - 32, first.length), java.util.Arrays.copyOfRange(second, second.length - 32, second.length)));
        client.destroyResumptionSecret();
    }

    @Test
    void duplicateSelectedPskProducesIllegalParameter() throws Exception {
        var config = QuicTlsTestSupport.clientConfig();
        var client = QuicTlsTestSupport.engine(config, new QuicSoConfig(), null, true, "localhost");
        var server = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig(), null);
        client.setResumptionPeerPort(19386);
        QuicResumptionCache.CLIENT.put(QuicVersion.VERSION_1, new byte[] { 19, 38, 6 }, new byte[32], 10, 0, config, "localhost", 19386, "neta-quic-test", QuicTlsTestSupport.certificate(), null);
        assertTrue(server.processClientHello(client.generateClientHello()));
        byte[] original = server.getServerHelloBytes();
        byte[] hello = java.util.Arrays.copyOf(original, original.length + 12);
        java.nio.ByteBuffer fields = java.nio.ByteBuffer.wrap(hello);
        int extensionLengthOffset = 4 + 2 + 32 + 1 + 2 + 1;
        int extensionLength = Short.toUnsignedInt(fields.getShort(extensionLengthOffset));
        fields.putShort(extensionLengthOffset, (short) (extensionLength + 12));
        fields.position(original.length);
        fields.put(hex("002900020000002900020000"));
        int bodyLength = hello.length - 4;
        hello[1] = (byte) (bodyLength >>> 16);
        hello[2] = (byte) (bodyLength >>> 8);
        hello[3] = (byte) bodyLength;
        assertEquals(47, QuicTlsAlertException.forHandshakeFailure(assertThrows(QuicTlsAlertException.class, () -> client.processServerHello(hello))));
        client.destroyResumptionSecret();
        server.destroyResumptionSecret();
    }

    private static byte[] hex(String value) {
        return HexFormat.of().parseHex(value);
    }
}
