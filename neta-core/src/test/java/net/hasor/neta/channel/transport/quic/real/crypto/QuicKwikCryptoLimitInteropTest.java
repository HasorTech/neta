/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.crypto;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.QuicException;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationPacketTrace;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.channel.transport.quic.real.KwikStreamExchange;
import net.hasor.neta.channel.transport.quic.real.handshake.KwikTransportPeer;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicConnection;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.common.EncryptionLevel;
import tech.kwik.core.frame.CryptoFrame;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.impl.Version;
import tech.kwik.core.server.ApplicationProtocolConnection;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class QuicKwikCryptoLimitInteropTest {
    @ParameterizedTest
    @CsvSource({ "V1,true", "V2,true", "V1,false", "V2,false" })
    void rejectsFragmentedTlsKeyUpdate(QuicVersion version, boolean netaServer) throws Exception {
        KwikStreamExchange.run(netaServer, version, QuicChannelMode.STREAM, tp -> {
        }, config -> {
        }, ctx -> {
        }, new KwikApplicationPacketTrace(), (channel, peer, trace) -> {
            channel.ping(3000).get(4, TimeUnit.SECONDS);
            // The server may have already sent a NewSessionTicket at this level.
            long offset = trace.sentPackets().stream().flatMap(packet -> packet.getFrames().stream()).filter(CryptoFrame.class::isInstance).map(CryptoFrame.class::cast).mapToLong(frame -> frame.getOffset() + frame.getLength()).max().orElse(0);
            var wire = Version.of(version);
            trace.sendAndAwaitAck(peer, new CryptoFrame(wire, offset, new byte[] { 24 }));
            channel.ping(3000).get(4, TimeUnit.SECONDS);
            peer.send(new CryptoFrame(wire, offset + 1, new byte[] { 0, 0, 1, 0 }), lost -> {
            }, true);
            trace.assertTransportClose(0x10a, 6);
        });
    }

    @ParameterizedTest
    @CsvSource({ "V1,true,Initial", "V2,true,Initial", "V1,false,Initial", "V2,false,Initial", "V1,true,Handshake", "V2,true,Handshake", "V1,false,Handshake", "V2,false,Handshake" })
    void handshakeCryptoWindowClosesWithBufferExceeded(QuicVersion version, boolean netaServer, EncryptionLevel level) throws Exception {
        verifyHandshakeRejection(version, netaServer, level, false);
    }

    @ParameterizedTest
    @CsvSource({ "V1,true,Initial", "V2,true,Initial", "V1,false,Initial", "V2,false,Initial", "V1,true,Handshake", "V2,true,Handshake", "V1,false,Handshake", "V2,false,Handshake" })
    void maxDataIsRejectedAtHandshakeLevels(QuicVersion version, boolean netaServer, EncryptionLevel level) throws Exception {
        verifyHandshakeRejection(version, netaServer, level, true);
    }

    private void verifyHandshakeRejection(QuicVersion version, boolean netaServer, EncryptionLevel level, boolean maxData) throws Exception {
        var manager = new NetManager();
        var initialized = new AtomicBoolean();
        var settings = KwikEndpoints.config(version, netaServer);
        try (var fragments = maxData ? KwikHandshakeFragments.withMaxData(Version.of(version), level) : new KwikHandshakeFragments(Version.of(version), level)) {
            if (netaServer) {
                var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> initialized.set(true), settings);
                var peer = KwikEndpoints.client(listener.getListenPort(), version).logger(fragments).socketFactory(destination -> fragments.socket()).build();
                try {
                    fragments.install((QuicConnectionImpl) peer);
                    try {
                        peer.connect();
                    } catch (IOException closedDuringConnect) {
                        // Initial rejection can arrive during connect; Handshake rejection can follow local TLS completion.
                    }
                    verifyRejection(fragments, maxData);
                } finally {
                    peer.close();
                }
            } else {
                try (var server = KwikTransportPeer.open(fragments.socket(), version, (handler, parameters) -> fragments.install((QuicConnectionImpl) handler), fragments)) {
                    server.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, peer) -> new ApplicationProtocolConnection() {
                    });
                    server.start();
                    var failure = assertThrows(ExecutionException.class, () -> manager.connectAsync(fragments.socket().getLocalSocketAddress(), ctx -> initialized.set(true), settings).get(6, TimeUnit.SECONDS));
                    assertEquals(maxData ? 0x0a : 0x0d, assertInstanceOf(QuicException.class, failure.getCause()).getErrorCode());
                    verifyRejection(fragments, maxData);
                }
            }
            assertFalse(initialized.get());
        } finally {
            manager.shutdown();
        }
    }

    private void verifyRejection(KwikHandshakeFragments fragments, boolean maxData) throws Exception {
        if (maxData) {
            fragments.verifyMaxDataRejected();
        } else {
            fragments.verifyOverflow();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,true", "V2,true", "V1,false", "V2,false" })
    void postHandshakeCryptoWindowClosesWithBufferExceeded(QuicVersion version, boolean netaServer) throws Exception {
        var manager = new NetManager();
        var settings = KwikEndpoints.config(version, netaServer);
        try (var fragments = new KwikHandshakeFragments(Version.of(version), EncryptionLevel.App)) {
            if (netaServer) {
                var connected = new CompletableFuture<QuicChannel>();
                var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                }, settings);
                KwikEndpoints.onConnection(listener, connected::complete);
                var peer = KwikEndpoints.client(listener.getListenPort(), version).logger(fragments).socketFactory(destination -> fragments.socket()).build();
                try {
                    peer.connect();
                    var channel = connected.get(4, TimeUnit.SECONDS);
                    channel.ping(3000).get(4, TimeUnit.SECONDS);
                    fragments.sendPostHandshakeOverflow((QuicConnectionImpl) peer);
                    fragments.verifyOverflow();
                } finally {
                    peer.close();
                }
            } else {
                var connected = new CompletableFuture<QuicConnection>();
                try (var server = KwikTransportPeer.open(fragments.socket(), version, (handler, parameters) -> {
                }, ticket -> List.of(), fragments)) {
                    server.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, peer) -> {
                        connected.complete(peer);
                        return new ApplicationProtocolConnection() {
                        };
                    });
                    server.start();
                    var channel = (QuicChannel) manager.connectAsync(fragments.socket().getLocalSocketAddress(), ctx -> {
                    }, settings).get(5, TimeUnit.SECONDS);
                    channel.ping(3000).get(4, TimeUnit.SECONDS);
                    fragments.sendPostHandshakeOverflow((QuicConnectionImpl) connected.get(4, TimeUnit.SECONDS));
                    fragments.verifyOverflow();
                }
            }
        } finally {
            manager.shutdown();
        }
    }

}
