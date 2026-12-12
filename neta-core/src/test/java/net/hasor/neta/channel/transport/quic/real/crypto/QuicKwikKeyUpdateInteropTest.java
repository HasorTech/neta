/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.crypto;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.DatagramPacket;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.QuicKeyUpdateTestSupport;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationPacketTrace;
import net.hasor.neta.channel.transport.quic.real.KwikDeferredDatagramSocket;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.channel.transport.quic.real.KwikStreamExchange;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.QuicStream;
import tech.kwik.core.crypto.Aead;
import tech.kwik.core.crypto.Aes128Gcm;
import tech.kwik.core.frame.ConnectionCloseFrame;
import tech.kwik.core.frame.PingFrame;
import tech.kwik.core.frame.StreamFrame;
import tech.kwik.core.impl.Role;
import tech.kwik.core.impl.Version;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class QuicKwikKeyUpdateInteropTest {
    @ParameterizedTest
    @CsvSource({ "true,V1,0", "false,V1,0", "true,V2,0", "false,V2,0", "true,V1,2", "false,V1,2", "true,V2,2", "false,V2,2" })
    void kwikKeyUpdateSurvivesResponseLoss(boolean server, QuicVersion version, int losses) throws Exception {
        try (var socket = new KeyPhaseSocket(version, server ? Role.Client : Role.Server, losses)) {
            KwikStreamExchange.run(server, version, QuicChannelMode.STREAM, KwikStreamExchange.echo(), socket, socket.trace, (channel, peer, trace) -> {
                channel.ping(3000).get(4, TimeUnit.SECONDS);
                trace.sendAndAwaitAck(peer, new PingFrame());
                socket.arm(peer.getSourceConnectionId().length);
                assertEquals("TLSv1.3", channel.getSslContext().getProtocol());
                assertEquals(KwikEndpoints.ALPN, channel.getSslContext().getApplicationProtocol());
                var stream = peer.createStream(true);
                for (int generation = 0; generation <= 2; generation++) {
                    socket.generation = generation;
                    byte[] request = ("new-phase-" + generation + "\n").getBytes(US_ASCII);
                    stream.getOutputStream().write(request);
                    stream.getOutputStream().flush();
                    assertArrayEquals(request, stream.getInputStream().readNBytes(request.length));
                    trace.sendAndAwaitAck(peer, new PingFrame());
                    socket.assertExchanged(generation, stream.getStreamId());
                }
                assertEquals(losses, socket.dropped.get());

                var incoming = new CompletableFuture<QuicStream>();
                peer.setPeerInitiatedStreamCallback(incoming::complete);
                var outbound = channel.newBidiStreamAsync().get(3, TimeUnit.SECONDS);
                outbound.sendData("confirmed-phase\n").get(3, TimeUnit.SECONDS);
                byte[] expected = "confirmed-phase\n".getBytes(US_ASCII);
                assertArrayEquals(expected, incoming.get(3, TimeUnit.SECONDS).getInputStream().readNBytes(expected.length));
            });
        }
    }

    enum KeyUsage {
        UPDATE,
        CONFIDENTIALITY,
        INTEGRITY
    }

    @ParameterizedTest
    @MethodSource("usageCases")
    void enforcesApplicationKeyUsage(boolean netaServer, QuicVersion version, KeyUsage usage) throws Exception {
        var phaseOneData = new CompletableFuture<Integer>();
        var phaseOneClose = new CompletableFuture<ConnectionCloseFrame>();
        var received = new AtomicInteger();
        var authenticated = new KwikApplicationPacketTrace() {
            private final ThreadLocal<byte[]> header = new ThreadLocal<>();

            @Override
            public void encrypted(String label, byte[] bytes) {
                if ("Frame header".equals(label)) {
                    header.set(bytes);
                }
            }

            @Override
            public synchronized void received(Instant time, int datagram, QuicPacket packet) {
                super.received(time, datagram, packet);
                byte[] bytes = header.get();
                header.remove();
                if (!(packet instanceof ShortHeaderPacket)) {
                    return;
                }
                received.incrementAndGet();
                assertNotNull(bytes, "authenticated short packet header");
                if ((bytes[0] & 4) == 0) {
                    return;
                }
                for (var frame : packet.getFrames()) {
                    if (frame instanceof StreamFrame stream)
                        phaseOneData.complete(stream.getStreamId());
                    if (frame instanceof ConnectionCloseFrame close)
                        phaseOneClose.complete(close);
                }
            }
        };
        KwikStreamExchange.run(netaServer, version, QuicChannelMode.STREAM, KwikStreamExchange.echo(), authenticated, (channel, peer, trace) -> {
            channel.ping(3000).get(4, TimeUnit.SECONDS);
            trace.sendAndAwaitAck(peer, new PingFrame());
            var closed = new CompletableFuture<Void>();
            channel.onClose(ignored -> closed.complete(null));
            if (usage == KeyUsage.CONFIDENTIALITY) {
                QuicKeyUpdateTestSupport.exhaustUnacknowledgedPhase(channel);
                assertThrows(ExecutionException.class, () -> channel.ping(3000).get(4, TimeUnit.SECONDS));
                var close = phaseOneClose.get(3, TimeUnit.SECONDS);
                assertTrue(close.hasTransportError());
                assertEquals(0x0f, close.getErrorCode());
                closed.get(3, TimeUnit.SECONDS);
            } else if (usage == KeyUsage.INTEGRITY) {
                QuicKeyUpdateTestSupport.exhaustIntegrityBudget(channel);
                Thread.sleep(150);
                var stream = peer.createStream(true);
                var before = received.get();
                stream.getOutputStream().write("integrity-limit".getBytes(US_ASCII));
                stream.getOutputStream().flush();
                trace.awaitSent(f -> f instanceof StreamFrame data && data.getStreamId() == stream.getStreamId() && data.getLength() == 15);
                closed.get(3, TimeUnit.SECONDS);
                Thread.sleep(450);
                assertEquals(before, received.get(), "protected reply after the integrity limit");
            } else {
                QuicKeyUpdateTestSupport.reachUpdateThreshold(channel);
                var stream = peer.createStream(true);
                var request = "updated-keys\n".getBytes(US_ASCII);
                stream.getOutputStream().write(request);
                stream.getOutputStream().flush();
                assertArrayEquals(request, stream.getInputStream().readNBytes(request.length));
                assertEquals(stream.getStreamId(), phaseOneData.get(3, TimeUnit.SECONDS));
                trace.sendAndAwaitAck(peer, new PingFrame());
            }
        });
    }

    static Stream<Arguments> usageCases() {
        return Stream.of(KeyUsage.values()).flatMap(usage -> Stream.of(QuicVersion.V1, QuicVersion.V2).flatMap(version -> Stream.of(true, false).map(server -> Arguments.of(server, version, usage))));
    }

    private static final class KeyPhaseSocket extends KwikDeferredDatagramSocket {
        private final    Version                    version;
        private final    Role                       sender;
        private final    int                        losses;
        final            AtomicInteger              dropped         = new AtomicInteger();
        private final    Map<Integer, Set<Integer>> sentStreams     = new ConcurrentHashMap<>();
        private final    Map<Integer, Set<Integer>> receivedStreams = new ConcurrentHashMap<>();
        private          Aead[]                     read;
        private          Aead[]                     write;
        private          long                       largest;
        private volatile int                        cidLength       = -1;
        volatile         int                        generation;

        final KwikApplicationPacketTrace trace = new KwikApplicationPacketTrace() {
            @Override
            public void secret(String label, byte[] secret) {
                if (label.equals(sender.name() + "ApplicationTrafficSecret: ")) {
                    write = phases(sender, secret);
                } else {
                    Role receiver = sender == Role.Client ? Role.Server : Role.Client;
                    if (label.equals(receiver.name() + "ApplicationTrafficSecret: "))
                        read = phases(receiver, secret);
                }
            }

            @Override
            public void sent(Instant time, List<QuicPacket> packets) {
                DatagramPacket datagram = take();
                if (datagram != null) {
                    try {
                        sendWithCurrentPhase(datagram, packets);
                    } catch (IOException failure) {
                        throw new UncheckedIOException(failure);
                    }
                }
                super.sent(time, packets);
            }
        };

        KeyPhaseSocket(QuicVersion version, Role sender, int losses) throws IOException {
            super(false);
            this.version = Version.of(version);
            this.sender = sender;
            this.losses = losses;
        }

        void arm(int sourceCidLength) {
            assertNotNull(read);
            assertNotNull(write);
            cidLength = sourceCidLength;
        }

        void assertExchanged(int phase, int streamId) {
            assertTrue(sentStreams.getOrDefault(phase, Set.of()).contains(streamId), "missing peer STREAM in generation " + phase);
            assertTrue(receivedStreams.getOrDefault(phase, Set.of()).contains(streamId), "missing authenticated Neta STREAM in generation " + phase);
        }

        private Aead[] phases(Role role, byte[] secret) {
            Aead[] result = new Aead[3];
            byte[] headerKey = null;
            for (int index = 0; index < result.length; index++) {
                int phase = index;
                var keys = new Aes128Gcm(version, role, false, secret, headerKey, new NullLogger()) {
                    @Override
                    public short getKeyPhase() {
                        return (short) (phase & 1);
                    }
                };
                result[index] = keys;
                headerKey = keys.getHp();
                secret = keys.computeNextApplicationTrafficSecret();
            }
            return result;
        }

        @Override
        protected boolean shouldDefer(DatagramPacket packet) {
            return cidLength >= 0;
        }

        private void sendWithCurrentPhase(DatagramPacket datagram, List<QuicPacket> packets) throws IOException {
            int phase = generation;
            for (var packet : packets) {
                if (!(packet instanceof ShortHeaderPacket))
                    continue;

                // A short-header packet is the last packet in its datagram. Reprotect before
                // transmission, keeping the sender's packet number, CID and recovery frames.
                var updated = new ShortHeaderPacket(version, packet.getDestinationConnectionId(), packet.getFrames());
                updated.setPacketNumber(packet.getPacketNumber());
                byte[] suffix = updated.generatePacketBytes(write[phase]);
                int offset = datagram.getOffset();
                int prefixLength = datagram.getLength() - packet.getSize();
                var bytes = ByteBuffer.allocate(prefixLength + suffix.length).put(datagram.getData(), offset, prefixLength).put(suffix).array();
                forward(new DatagramPacket(bytes, bytes.length, datagram.getSocketAddress()));
                recordStreams(sentStreams, phase, packet);
                return;
            }
            forward(datagram);
        }

        @Override
        public void receive(DatagramPacket datagram) throws IOException {
            int capacity = datagram.getLength();
            do {
                datagram.setLength(capacity);
                super.receive(datagram);
            } while (inspect(datagram));
        }

        private boolean inspect(DatagramPacket datagram) throws IOException {
            int length = cidLength;
            int offset = datagram.getOffset();
            byte[] bytes = datagram.getData();
            int sample = offset + 1 + length + 4;
            if (length < 0 || (bytes[offset] & 0x80) != 0 || sample + 16 > offset + datagram.getLength())
                return false;
            int phase = generation;
            byte[] mask = read[phase].createHeaderProtectionMask(Arrays.copyOfRange(bytes, sample, sample + 16));
            int keyBit = ((bytes[offset] ^ mask[0]) & 4) >>> 2;
            if (keyBit != (phase & 1) && phase > 0)
                phase--;
            try {
                var packet = new ShortHeaderPacket(version);
                byte[] copy = Arrays.copyOfRange(bytes, offset, offset + datagram.getLength());
                packet.parse(ByteBuffer.wrap(copy), read[phase], largest, new NullLogger(), length);
                largest = Math.max(largest, packet.getPacketNumber());
                if (keyBit == 1 && dropped.get() < losses) {
                    dropped.incrementAndGet();
                    return true;
                }
                recordStreams(receivedStreams, phase, packet);
            } catch (Exception failure) {
                throw new IOException("Cannot authenticate Neta generation " + phase, failure);
            }
            return false;
        }

        private static void recordStreams(Map<Integer, Set<Integer>> seen, int phase, QuicPacket packet) {
            for (var frame : packet.getFrames()) {
                if (frame instanceof StreamFrame stream && stream.getLength() > 0)
                    seen.computeIfAbsent(phase, ignored -> ConcurrentHashMap.newKeySet()).add(stream.getStreamId());
            }
        }
    }
}
