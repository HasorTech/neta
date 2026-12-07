/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.handshake;
import java.io.IOException;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.QuicException;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.impl.Role;
import tech.kwik.core.impl.TransportParameters;
import tech.kwik.core.impl.Version;
import tech.kwik.core.server.ApplicationProtocolConnection;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class QuicKwikVersionValidationInteropTest {
    @ParameterizedTest
    @CsvSource({ "WRONG,17", "ZERO,8", "OMITTED,17", "EMPTY,17" })
    void netaClientRejectsInvalidVersionInformation(VersionOffer offer, long errorCode) throws Exception {
        var trace = new KwikVersionTrace(QuicVersion.V2, Role.Server);
        var manager = new NetManager();
        var initialized = new AtomicBoolean();
        var initial = offer == VersionOffer.EMPTY ? QuicVersion.V1 : QuicVersion.V2;
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var server = KwikTransportPeer.openSingleVersion(socket, QuicVersion.V2, offer::apply, trace)) {
            server.registerApplicationProtocol(KwikEndpoints.ALPN, (protocol, peer) -> new ApplicationProtocolConnection() {
            });
            server.start();
            var failure = assertThrows(ExecutionException.class, () -> manager.connectAsync(socket.getLocalSocketAddress(), ctx -> initialized.set(true), KwikEndpoints.config(initial, false)).get(6, TimeUnit.SECONDS));
            assertEquals(errorCode, assertInstanceOf(QuicException.class, failure.getCause()).getErrorCode());
            trace.verify(offer.chosen, offer.available, errorCode);
            assertFalse(initialized.get());
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "WRONG,17", "ZERO,8", "OMITTED,17" })
    void netaServerRejectsInvalidVersionInformation(VersionOffer offer, long errorCode) throws Exception {
        var trace = new KwikVersionTrace(QuicVersion.V2, Role.Client);
        var manager = new NetManager();
        var initialized = new AtomicBoolean();
        try {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> initialized.set(true), KwikEndpoints.config(QuicVersion.V1, true));
            var peer = KwikEndpoints.client(listener.getListenPort(), QuicVersion.V2).logger(trace).build();
            try {
                KwikTransportPeer.configureClientTransportParameters(peer, QuicVersion.V2, offer::apply);
                assertThrows(IOException.class, peer::connect);
                trace.verify(offer.chosen, offer.available, errorCode);
                assertFalse(initialized.get());
            } finally {
                peer.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    private enum VersionOffer {
        WRONG(Version.QUIC_version_1, List.of(Version.QUIC_version_1)),
        ZERO(Version.QUIC_version_2, List.of(Version.parse(0))),
        OMITTED(null, List.of()),
        EMPTY(Version.QUIC_version_2, List.of());

        private final Version       chosen;
        private final List<Version> available;

        VersionOffer(Version chosen, List<Version> available) {
            this.chosen = chosen;
            this.available = available;
        }

        void apply(TransportParameters parameters) {
            parameters.setVersionInformation(chosen == null ? null : new TransportParameters.VersionInformation(chosen, available));
        }
    }
}
