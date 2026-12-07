/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.handshake;
import java.io.IOException;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.agent15.extension.CertificateAuthoritiesExtension;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.server.ApplicationProtocolConnection;
import static net.hasor.neta.channel.transport.quic.real.handshake.KwikTlsCertificates.selectionCa;
import static net.hasor.neta.channel.transport.quic.real.handshake.KwikTlsExchange.*;
import static org.junit.jupiter.api.Assertions.*;

class QuicKwikTlsExtensionsInteropTest {
    @ParameterizedTest
    @CsvSource({ "V1,21", "V2,21", "V1,17", "V2,17" })
    void acceptsClientHelloPaddingAndDeprecatedStatusRequest(QuicVersion version, int extension) throws Exception {
        var manager = new NetManager();
        var settings = KwikEndpoints.config(version, true);
        try {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), echoInNeta(), settings);
            var peer = KwikEndpoints.client(listener.getListenPort(), version).build();
            try {
                KwikTransportPeer.addClientExtension(peer, extension, extension == 21 ? new byte[13] : new byte[] { 0, 7, 2, 0, 4, 0, 0, 0, 0 });
                verifySelectedIdentity(peer, settings.getSslConfig().getCertChainDirect()[0]);
            } finally {
                peer.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,sni-value,306", "V2,sni-value,306", "V1,sni-unsolicited,366", "V2,sni-unsolicited,366", "V1,early,366", "V2,early,366", "V1,oid,303", "V2,oid,303", "V1,authorities,303", "V2,authorities,303", "V1,status2,303", "V2,status2,303", "V1,padding,303", "V2,padding,303", "V1,auth,303", "V2,auth,303" })
    void rejectsInvalidEncryptedExtension(QuicVersion version, String scenario, long code) throws Exception {
        rejectsServerExtension(version, scenario, code, false);
    }

    @ParameterizedTest
    @CsvSource({ "V1,oid", "V2,oid", "V1,authorities", "V2,authorities", "V1,status2", "V2,status2", "V1,padding", "V2,padding", "V1,auth", "V2,auth" })
    void rejectsMisplacedServerHelloExtension(QuicVersion version, String extension) throws Exception {
        rejectsServerExtension(version, extension, 0x12f, true);
    }

    private void rejectsServerExtension(QuicVersion version, String scenario, long code, boolean serverHello) throws Exception {
        var settings = KwikEndpoints.config(version, false);
        var extension = switch (scenario) {
            case "sni-value" -> KwikTransportPeer.wireExtension(0, new byte[] { 'x' });
            case "sni-unsolicited" -> {
                settings.getSslConfig().setSniHostName(null);
                yield KwikTransportPeer.wireExtension(0, new byte[0]);
            }
            case "early" -> KwikTransportPeer.wireExtension(42, new byte[0]);
            case "oid" -> KwikTransportPeer.wireExtension(48, new byte[2]);
            case "authorities" -> new CertificateAuthoritiesExtension(selectionCa.getSubjectX500Principal());
            case "status2" -> KwikTransportPeer.wireExtension(17, new byte[0]);
            case "padding" -> KwikTransportPeer.wireExtension(21, new byte[13]);
            case "auth" -> KwikTransportPeer.wireExtension(49, new byte[0]);
            default -> throw new AssertionError(scenario);
        };
        var trace = new CloseCodeTrace();
        var initialized = new AtomicBoolean();
        var manager = new NetManager();
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            var server = serverHello ? KwikTransportPeer.openWithServerHelloExtension(socket, version, extension, trace) : KwikTransportPeer.openWithEncryptedExtension(socket, version, extension, trace);
            try {
                server.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, peer) -> new ApplicationProtocolConnection() {
                });
                server.start();
                var attempt = manager.connectAsync(socket.getLocalSocketAddress(), ctx -> initialized.set(true), settings);
                var failure = assertThrows(ExecutionException.class, () -> attempt.get(5, TimeUnit.SECONDS));
                assertInstanceOf(javax.net.ssl.SSLHandshakeException.class, failure.getCause());
                assertEquals(code, trace.code.get(4, TimeUnit.SECONDS));
                assertFalse(initialized.get());
            } finally {
                KwikEndpoints.closeTestServer(server);
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,49,306", "V2,49,306", "V1,48,303", "V2,48,303" })
    void rejectsInvalidClientHelloAuthExtension(QuicVersion version, int extension, long code) throws Exception {
        var manager = new NetManager();
        var initialized = new AtomicBoolean();
        var trace = new CloseCodeTrace();
        try {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> initialized.set(true), KwikEndpoints.config(version, true));
            var peer = KwikEndpoints.client(listener.getListenPort(), version).logger(trace).build();
            try {
                KwikTransportPeer.addClientExtension(peer, extension, extension == 49 ? new byte[] { 'x' } : new byte[2]);
                assertThrows(IOException.class, peer::connect);
                assertEquals(code, trace.code.get(4, TimeUnit.SECONDS));
                assertFalse(initialized.get());
            } finally {
                peer.close();
            }
        } finally {
            manager.shutdown();
        }
    }
}
