/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.tls;
import java.util.Arrays;
import java.util.Map;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import net.hasor.neta.channel.transport.quic.QuicSoConfig;
import static net.hasor.cobble.reflect.FieldUtils.readDeclaredField;
import static net.hasor.neta.channel.transport.quic.parameter.QuicTransportParameterIds.*;
import static org.junit.jupiter.api.Assertions.*;

public final class QuicTicketTestSupport {
    private QuicTicketTestSupport() {
    }

    public static int clientTicketCount(QuicSoConfig config, int peerPort) {
        return clientTicketCount(config, peerPort, ignored -> true);
    }

    private static int clientTicketCount(QuicSoConfig config, int peerPort, Predicate<QuicResumptionCache.Session> filter) {
        var sessions = QuicResumptionCache.CLIENT.clientTicketSnapshots(config.getSslConfig(), peerPort);
        try {
            return (int) sessions.stream().filter(filter).count();
        } finally {
            sessions.forEach(QuicResumptionCache.Session::close);
        }
    }

    public static void assertTicketDatagramLimit(QuicSoConfig config, int port, long limit) {
        assertEquals(1, clientTicketCount(config, port, session -> session.earlyDataParameters != null && Long.valueOf(limit).equals(session.earlyDataParameters.get(PARAM_MAX_DATAGRAM_FRAME_SIZE))));
    }

    public static void verifyClientEarlyDataTicket(QuicSoConfig config, int port, boolean enabled) {
        assertEquals(1, clientTicketCount(config, port, session -> {
            var remembered = session.earlyDataParameters;
            if (enabled) {
                assertNotNull(remembered);
                assertEquals(Map.ofEntries(Map.entry(PARAM_MAX_IDLE_TIMEOUT, 43210L), Map.entry(PARAM_MAX_UDP_PAYLOAD_SIZE, 1400L), Map.entry(PARAM_INITIAL_MAX_DATA, 8301L), Map.entry(PARAM_INITIAL_MAX_STREAM_DATA_BIDI_LOCAL, 701L), Map.entry(PARAM_INITIAL_MAX_STREAM_DATA_BIDI_REMOTE, 702L), Map.entry(PARAM_INITIAL_MAX_STREAM_DATA_UNI, 703L), Map.entry(PARAM_INITIAL_MAX_STREAMS_BIDI, 11L), Map.entry(PARAM_INITIAL_MAX_STREAMS_UNI, 12L), Map.entry(PARAM_ACTIVE_CONNECTION_ID_LIMIT, 5L), Map.entry(PARAM_DISABLE_ACTIVE_MIGRATION, 1L), Map.entry(PARAM_MAX_DATAGRAM_FRAME_SIZE, 987L)), remembered);
            } else {
                assertNull(remembered);
            }
            return true;
        }));
    }

    public static void addClientTicketWithoutPeerIdentity(QuicSoConfig config, int port) {
        var existing = new java.util.ArrayList<QuicResumptionCache.Session>();
        assertEquals(1, clientTicketCount(config, port, existing::add));
        var valid = existing.get(0);
        byte[] label = { 1, 2, 3 };
        assertTrue(QuicResumptionCache.CLIENT.put(config.getQuicVersion().getVersion(), label, new byte[32], 60, 0, valid.sslConfig, valid.peerHost, port, valid.alpn, null, null));
        assertEquals(2, clientTicketCount(config, port));
    }

    public static boolean rememberClientTicket(int version, byte[] ticket, byte[] psk, long lifetime, long ageAdd, net.hasor.neta.codec.ssl.SslCertConfig ssl, String host, int port, String alpn, java.security.cert.X509Certificate[] peerChain, java.security.cert.X509Certificate[] localChain) {
        return QuicResumptionCache.CLIENT.put(version, ticket, psk, lifetime, ageAdd, ssl, host, port, alpn, peerChain, localChain);
    }

    // Inspect the original arrays. The public PSK accessor returns a defensive copy.
    public static BooleanSupplier watchResumptionErasure(QuicTlsEngine engine, byte[] expectedPsk) throws IllegalAccessException {
        byte[] offered = (byte[]) readDeclaredField(engine, "resumptionPsk", true);
        var session = (QuicResumptionCache.Session) readDeclaredField(engine, "resumptionSession", true);
        assertArrayEquals(expectedPsk, offered);
        assertNotNull(session);
        assertArrayEquals(expectedPsk, session.psk());
        var erased = watchPskErasure(session);
        return () -> Arrays.equals(offered, new byte[offered.length]) && erased.getAsBoolean();
    }

    public static void assertNoResumptionOffer(QuicTlsEngine engine) throws IllegalAccessException {
        assertNull(readDeclaredField(engine, "resumptionPsk", true));
        assertNull(readDeclaredField(engine, "resumptionSession", true));
    }

    static BooleanSupplier watchTicketErasure(QuicResumptionCache cache, byte[] ticket, net.hasor.neta.codec.ssl.SslCertConfig config) throws IllegalAccessException {
        synchronized (cache) {
            Map<?, ?> sessions = (Map<?, ?>) readDeclaredField(cache, "sessions", true);
            for (Object value : sessions.values()) {
                var session = (QuicResumptionCache.Session) value;
                if (session.sslConfig == config && Arrays.equals(ticket, session.ticket())) {
                    return watchPskErasure(session);
                }
            }
        }
        throw new AssertionError("Ticket missing before cleanup");
    }

    static BooleanSupplier watchPskErasure(QuicResumptionCache.Session session) throws IllegalAccessException {
        byte[] psk = (byte[]) readDeclaredField(session, "psk", true);
        byte[] zeros = new byte[psk.length];
        return () -> {
            synchronized (session) {
                if (!Arrays.equals(psk, zeros)) {
                    return false;
                }
                try {
                    session.ticket();
                    return false;
                } catch (IllegalStateException closed) {
                    return true;
                }
            }
        };
    }
}
