/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.recovery;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.QuicPacketNumberTestSupport;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationPacketTrace;
import net.hasor.neta.channel.transport.quic.real.KwikStreamExchange;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.common.PnSpace;
import tech.kwik.core.crypto.Aead;
import tech.kwik.core.crypto.Aes128Gcm;
import tech.kwik.core.frame.AckFrame;
import tech.kwik.core.frame.PingFrame;
import tech.kwik.core.frame.QuicFrame;
import tech.kwik.core.impl.Role;
import tech.kwik.core.impl.Version;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class QuicKwikPacketNumberInteropTest {
    private static final long LIMIT = 1L << 62;
    private static final long LAST  = LIMIT - 2;

    @ParameterizedTest
    @CsvSource({ "true,V1", "false,V1", "true,V2", "false,V2" })
    void acknowledgesReorderedPacketAtUpperReconstructionBoundary(boolean server, QuicVersion version) throws Exception {
        try (var socket = new PacketSocket()) {
            var trace = new NumberTrace(version);
            KwikStreamExchange.run(server, version, QuicChannelMode.STREAM, KwikStreamExchange.echo(), socket, trace, (channel, peer, packets) -> {
                channel.ping(3000).get(4, TimeUnit.SECONDS);
                var keys = trace.applicationKeys(server ? Role.Client : Role.Server);
                byte[] cid = peer.getConnectionIdManager().getPeerConnectionId((InetSocketAddress) socket.remote);
                long older = LIMIT - 256;
                long newer = LIMIT - 129;
                QuicPacketNumberTestSupport.seedReceivedApplicationNumber(channel, LIMIT - 260);
                socket.sendNumber(keys, cid, newer, 2, new PingFrame());
                socket.sendNumber(keys, cid, older, 1, new PingFrame());
                packets.awaitReceived(frame -> acknowledges(frame, newer));
                packets.awaitReceived(frame -> acknowledges(frame, older));
                packets.nextPing = new CompletableFuture<>();
                var ping = channel.ping(3000);
                long pingNumber = packets.nextPing.get(3, TimeUnit.SECONDS);
                socket.sendNumber(keys, cid, newer + 1, 2, new AckFrame(pingNumber));
                ping.get(4, TimeUnit.SECONDS);
            });
        }
    }

    @ParameterizedTest
    @CsvSource({ "true,V1", "false,V1", "true,V2", "false,V2" })
    void packetNumberExhaustionClosesWithoutSendingAnotherDatagram(boolean server, QuicVersion version) throws Exception {
        try (var socket = new PacketSocket()) {
            var trace = new NumberTrace(version);
            KwikStreamExchange.run(server, version, QuicChannelMode.STREAM, KwikStreamExchange.echo(), socket, trace, (channel, peer, packets) -> {
                channel.ping(3000).get(4, TimeUnit.SECONDS);
                synchronized (packets) {
                    assertEquals(Map.of(PnSpace.Initial, 0L, PnSpace.Handshake, 0L, PnSpace.App, 0L), packets.first);
                }
                socket.cidLength = peer.getSourceConnectionId().length;
                socket.version = Version.of(version);
                socket.readKeys = trace.applicationKeys(server ? Role.Server : Role.Client);
                var ping = QuicPacketNumberTestSupport.pingWithLastUsableNumber(channel);
                var last = socket.lastPacket.get(3, TimeUnit.SECONDS);
                assertEquals(LAST, last.getPacketNumber());
                assertTrue(last.getFrames().stream().anyMatch(PingFrame.class::isInstance));
                peer.send(new AckFrame(LAST), discarded -> {
                }, true);
                ping.get(4, TimeUnit.SECONDS);
                assertThrows(ExecutionException.class, () -> channel.ping(1000).get(2, TimeUnit.SECONDS));
                assertTrue(channel.isClose());
                assertThrows(java.util.concurrent.TimeoutException.class, () -> socket.afterLast.get(350, TimeUnit.MILLISECONDS));
            });
        }
    }

    private static boolean acknowledges(QuicFrame frame, long number) {
        return frame instanceof AckFrame ack && ack.getAcknowledgedRanges().stream().anyMatch(range -> range.contains(number));
    }

    private static final class NumberTrace extends KwikApplicationPacketTrace {
        final         Map<PnSpace, Long>      first = new EnumMap<>(PnSpace.class);
        volatile      CompletableFuture<Long> nextPing;
        private final Version                 version;
        private final Map<Role, Aead>         keys  = new EnumMap<>(Role.class);

        NumberTrace(QuicVersion version) {
            this.version = Version.of(version);
        }

        @Override
        public synchronized void secret(String label, byte[] secret) {
            for (Role role : Role.values()) {
                if (label.equals(role.name() + "ApplicationTrafficSecret: ")) {
                    keys.put(role, new Aes128Gcm(version, role, false, secret, null, new NullLogger()));
                }
            }
        }

        synchronized Aead applicationKeys(Role sender) {
            var aead = keys.get(sender);
            assertNotNull(aead, "Kwik did not report application keys for " + sender);
            return aead;
        }

        @Override
        public synchronized void received(Instant time, int datagram, QuicPacket packet) {
            super.received(time, datagram, packet);
            if (packet.getPnSpace() != null && packet.getPacketNumber() != null) {
                first.putIfAbsent(packet.getPnSpace(), packet.getPacketNumber());
            }
            var pending = nextPing;
            if (pending != null && packet instanceof ShortHeaderPacket && packet.getFrames().stream().anyMatch(PingFrame.class::isInstance)) {
                pending.complete(packet.getPacketNumber());
            }
        }
    }

    private static final class PacketSocket extends DatagramSocket {
        final    CompletableFuture<ShortHeaderPacket> lastPacket = new CompletableFuture<>();
        final    CompletableFuture<Void>              afterLast  = new CompletableFuture<>();
        volatile SocketAddress                        remote;
        volatile Aead                                 readKeys;
        Version version;
        int     cidLength;

        PacketSocket() throws IOException {
            super(new InetSocketAddress("127.0.0.1", 0));
        }

        void sendNumber(Aead keys, byte[] cid, long number, int width, QuicFrame frame) throws IOException {
            // Kwik's encoder accepts packet numbers only up to four bytes.
            // Use its AEAD with the full packet number and put only the selected low bytes on the wire.
            var header = ByteBuffer.allocate(1 + cid.length + width);
            header.put((byte) (0x40 | (keys.getKeyPhase() << 2) | (width - 1))).put(cid);
            for (int i = width - 1; i >= 0; i--) {
                header.put((byte) (number >>> (8 * i)));
            }
            byte[] nonce = keys.getIv().clone();
            for (int i = 0; i < Long.BYTES; i++) {
                nonce[nonce.length - 1 - i] ^= (byte) (number >>> (8 * i));
            }
            var payload = ByteBuffer.allocate(Math.max(4, frame.getFrameLength()));
            frame.serialize(payload);
            byte[] ciphertext = keys.aeadEncrypt(header.array(), payload.array(), nonce);
            byte[] mask = keys.createHeaderProtectionMask(Arrays.copyOfRange(ciphertext, 4 - width, 20 - width));
            byte[] wire = ByteBuffer.allocate(header.capacity() + ciphertext.length).put(header.array()).put(ciphertext).array();
            wire[0] ^= (byte) (mask[0] & 0x1f);
            for (int i = 0; i < width; i++) {
                wire[1 + cid.length + i] ^= mask[i + 1];
            }
            send(new DatagramPacket(wire, wire.length, remote));
        }

        @Override
        public void receive(DatagramPacket datagram) throws IOException {
            super.receive(datagram);
            remote = datagram.getSocketAddress();
            Aead keys = readKeys;
            if (keys == null)
                return;
            if (lastPacket.isDone()) {
                afterLast.complete(null);
                return;
            }
            int start = datagram.getOffset();
            if ((datagram.getData()[start] & 0xc0) != 0x40)
                return;
            var packet = new ShortHeaderPacket(version);
            try {
                var copy = ByteBuffer.wrap(Arrays.copyOfRange(datagram.getData(), start, start + datagram.getLength()));
                packet.parse(copy, keys, LAST - 1, new tech.kwik.core.log.NullLogger(), cidLength);
                if (packet.getPacketNumber() == LAST)
                    lastPacket.complete(packet);
            } catch (tech.kwik.core.impl.DecryptionException | tech.kwik.core.impl.InvalidPacketException ignored) {
                // Earlier packets were encoded against the ordinary low packet-number window.
            } catch (tech.kwik.core.impl.TransportError error) {
                lastPacket.completeExceptionally(error);
            }
        }
    }
}
