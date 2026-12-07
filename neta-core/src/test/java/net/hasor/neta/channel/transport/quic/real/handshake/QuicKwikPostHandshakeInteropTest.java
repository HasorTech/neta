/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.handshake;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.QuicTlsTestSupport;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationPacketTrace;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.channel.transport.quic.real.KwikStreamExchange;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.agent15.handshake.NewSessionTicketMessage;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.frame.CryptoFrame;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.impl.TransportParameters;
import tech.kwik.core.impl.Version;
import tech.kwik.core.server.ApplicationProtocolConnection;
import static org.junit.jupiter.api.Assertions.assertEquals;

@Timeout(20)
class QuicKwikPostHandshakeInteropTest {
    enum Message {
        ABSENT,
        ENABLED,
        INVALID,
        CERTIFICATE_REQUEST,
        REORDERED,
        PADDING,
        UNKNOWN
    }

    @ParameterizedTest
    @CsvSource({ "V1,ENABLED", "V2,ENABLED", "V1,CERTIFICATE_REQUEST", "V2,CERTIFICATE_REQUEST" })
    void serverRejectsPostHandshakeClientMessage(QuicVersion version, Message mode) throws Exception {
        KwikStreamExchange.run(true, version, QuicChannelMode.STREAM, tp -> {
        }, config -> {
        }, ctx -> {
        }, new KwikApplicationPacketTrace(), (channel, peer, trace) -> deliverSplit(channel, peer, trace, Version.of(version), message(mode), 0x10a));
    }

    @ParameterizedTest
    @CsvSource({ "V1,ABSENT", "V2,ABSENT", "V1,ENABLED", "V2,ENABLED", "V1,INVALID", "V2,INVALID", "V1,CERTIFICATE_REQUEST", "V2,CERTIFICATE_REQUEST", "V1,PADDING", "V2,PADDING", "V1,UNKNOWN", "V2,UNKNOWN", "V1,REORDERED", "V2,REORDERED" })
    void clientProcessesPostHandshakeServerMessage(QuicVersion version, Message mode) throws Exception {
        var manager = new NetManager();
        var trace = new KwikApplicationPacketTrace();
        var settings = KwikEndpoints.config(version, false);
        var connected = new CompletableFuture<QuicConnectionImpl>();
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var server = KwikTransportPeer.open(socket, version, (handler, tp) -> setRememberedLimits(tp), ticket -> List.of(), trace)) {
            server.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, peer) -> {
                connected.complete((QuicConnectionImpl) peer);
                return new ApplicationProtocolConnection() {
                };
            });
            server.start();
            var channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), ctx -> {
            }, settings).get(6, TimeUnit.SECONDS);
            var peer = connected.get(4, TimeUnit.SECONDS);
            int port = socket.getLocalPort();
            assertEquals(0, QuicTlsTestSupport.clientTicketCount(settings, port));
            var wire = Version.of(version);
            var bytes = message(mode);
            int error = switch (mode) {
                case PADDING -> 0x12f;
                case INVALID, CERTIFICATE_REQUEST -> 0x0a;
                default -> 0;
            };
            if (mode == Message.REORDERED) {
                // All non-prefix fragments arrive in descending offset order.
                int chunk = 900;
                for (int at = (bytes.length - 1) / chunk * chunk; at > 0; at -= chunk) {
                    trace.sendAndAwaitAck(peer, new CryptoFrame(wire, at, Arrays.copyOfRange(bytes, at, Math.min(bytes.length, at + chunk))));
                }
                assertEquals(0, QuicTlsTestSupport.clientTicketCount(settings, port));
                trace.sendAndAwaitAck(peer, new CryptoFrame(wire, 0, Arrays.copyOf(bytes, chunk)));
            } else {
                deliverSplit(channel, peer, trace, wire, bytes, error);
            }
            if (error == 0) {
                channel.ping(2000).get(3, TimeUnit.SECONDS);
                QuicTlsTestSupport.verifyClientEarlyDataTicket(settings, port, mode == Message.ENABLED);
            } else {
                assertEquals(0, QuicTlsTestSupport.clientTicketCount(settings, port));
            }
        } finally {
            manager.shutdown();
        }
    }

    private static void deliverSplit(QuicChannel channel, QuicConnectionImpl peer, KwikApplicationPacketTrace trace, Version version, byte[] bytes, int error) throws Exception {
        trace.sendAndAwaitAck(peer, new CryptoFrame(version, 0, Arrays.copyOf(bytes, 3)));
        channel.ping(2000).get(3, TimeUnit.SECONDS);
        var rest = new CryptoFrame(version, 3, Arrays.copyOfRange(bytes, 3, bytes.length));
        if (error == 0) {
            trace.sendAndAwaitAck(peer, rest);
        } else {
            peer.send(rest, lost -> {
            }, true);
            trace.assertTransportClose(error, 6);
        }
    }

    private static byte[] message(Message mode) {
        if (mode == Message.CERTIFICATE_REQUEST) {
            // Nonempty request context and signature_algorithms offering rsa_pss_rsae_sha256.
            return HexFormat.of().parseHex("0d0000100561667465720008000d000400020804");
        }
        byte[] identity = mode == Message.REORDERED ? new byte[8400] : new byte[] { 1, 2, 3 };
        byte[] nonce = { 1 };
        if (mode == Message.ENABLED || mode == Message.INVALID) {
            long limit = mode == Message.ENABLED ? 0xffffffffL : 0;
            return new NewSessionTicketMessage(3600, 123, nonce, identity, limit).getBytes();
        }
        var ordinary = new NewSessionTicketMessage(3600, 123, nonce, identity).getBytes();
        if (mode != Message.PADDING && mode != Message.UNKNOWN)
            return ordinary;
        var result = Arrays.copyOf(ordinary, ordinary.length + 5);
        var wire = ByteBuffer.wrap(result);
        wire.putInt(0, 0x04000000 | (result.length - 4));
        wire.position(ordinary.length - 2);
        wire.putShort((short) 5).putShort((short) (mode == Message.PADDING ? 21 : 0xfefe)).putShort((short) 1).put((byte) 0);
        return result;
    }

    private static void setRememberedLimits(TransportParameters tp) {
        tp.setMaxIdleTimeout(43210);
        tp.setMaxUdpPayloadSize(1400);
        tp.setInitialMaxData(8301);
        tp.setInitialMaxStreamDataBidiLocal(701);
        tp.setInitialMaxStreamDataBidiRemote(702);
        tp.setInitialMaxStreamDataUni(703);
        tp.setInitialMaxStreamsBidi(11);
        tp.setInitialMaxStreamsUni(12);
        tp.setActiveConnectionIdLimit(5);
        tp.setDisableMigration(true);
        tp.setMaxDatagramFrameSize(987);
    }
}
