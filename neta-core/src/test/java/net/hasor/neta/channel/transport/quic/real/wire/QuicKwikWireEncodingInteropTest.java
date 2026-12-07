/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.wire;
import java.io.IOException;
import java.net.DatagramPacket;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.QuicPacketNumberTestSupport;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationPacketTrace;
import net.hasor.neta.channel.transport.quic.real.KwikDeferredDatagramSocket;
import net.hasor.neta.channel.transport.quic.real.KwikStreamExchange;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.crypto.Aead;
import tech.kwik.core.crypto.Aes128Gcm;
import tech.kwik.core.frame.AckFrame;
import tech.kwik.core.frame.StreamFrame;
import tech.kwik.core.impl.Role;
import tech.kwik.core.impl.Version;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class QuicKwikWireEncodingInteropTest {
    static Stream<Arguments> gaps() {
        return Stream.of(QuicVersion.V1, QuicVersion.V2).flatMap(version -> Stream.of(true, false).flatMap(server -> Stream.of(1, 160, 32780, 8388620).map(gap -> Arguments.of(server, version, gap))));
    }

    @ParameterizedTest
    @MethodSource("gaps")
    void acknowledgesBothSidesAndDecodesFirstPacket(boolean server, QuicVersion version, int gap) throws Exception {
        KwikStreamExchange.run(server, version, QuicChannelMode.STREAM, KwikStreamExchange.echo(), new Trace(), (channel, peer, trace) -> {
            channel.ping(3000).get(4, TimeUnit.SECONDS);
            long skipped = QuicPacketNumberTestSupport.skipApplicationNumbers(channel, gap);
            assertTrue(skipped > 0);
            long first = skipped + gap;
            channel.ping(3000).get(4, TimeUnit.SECONDS);
            var stream = peer.createStream(true);
            byte[] request = "after-gap\n".getBytes(US_ASCII);
            stream.getOutputStream().write(request);
            stream.getOutputStream().flush();
            assertArrayEquals(request, stream.getInputStream().readNBytes(request.length));
            trace.awaitSent(frame -> frame instanceof AckFrame ack && ack.getAcknowledgedRanges().stream().anyMatch(range -> range.contains(first)));
            if (gap > 1) {
                int width = gap == 160 ? 2 : gap == 32780 ? 3 : 4;
                assertTrue(first < 1L << (8 * (width - 1)));
                assertEquals(width, trace.widths.get(first));
            }
            synchronized (trace) {
                var ranges = trace.sentPackets().stream().flatMap(packet -> packet.getFrames().stream()).filter(AckFrame.class::isInstance).map(AckFrame.class::cast).flatMap(ack -> ack.getAcknowledgedRanges().stream()).toList();
                assertTrue(ranges.stream().anyMatch(range -> range.getLargest() < skipped));
                assertTrue(ranges.stream().allMatch(range -> range.getLargest() < skipped || range.getSmallest() >= first));
            }
        });
    }

    @ParameterizedTest
    @CsvSource({ "true,V1", "true,V2", "false,V1", "false,V2" })
    void acceptsWideStreamFieldsAcrossPacketBoundaries(boolean server, QuicVersion version) throws Exception {
        KwikStreamExchange.run(server, version, QuicChannelMode.STREAM, KwikStreamExchange.echo(), new KwikApplicationPacketTrace(), (channel, peer, trace) -> {
            var stream = peer.createStream(true);
            byte[] request = ("q".repeat(4096) + "\n").getBytes(US_ASCII);
            for (int offset = 0; offset < request.length; offset += 900) {
                byte[] chunk = Arrays.copyOfRange(request, offset, Math.min(offset + 900, request.length));
                // Wait for each packet's ACK so different offsets necessarily cross packet boundaries.
                trace.sendAndAwaitAck(peer, new WideStreamFrame(stream.getStreamId(), offset, chunk));
            }
            assertArrayEquals(request, stream.getInputStream().readNBytes(request.length));
        });
    }

    @ParameterizedTest
    @CsvSource({ "true,V1,0", "true,V1,1", "true,V2,0", "true,V2,1", "false,V1,0", "false,V1,1", "false,V2,0", "false,V2,1" })
    void acceptsAuthenticatedSpinBit(boolean server, QuicVersion version, int spin) throws Exception {
        try (var socket = new SpinSocket(spin, version, server ? Role.Client : Role.Server)) {
            KwikStreamExchange.run(server, version, QuicChannelMode.STREAM, KwikStreamExchange.echo(), socket, socket.trace, (channel, peer, trace) -> {
                socket.arm();
                byte[] request = "spin-bit\n".getBytes(US_ASCII);
                var stream = peer.createStream(true);
                stream.getOutputStream().write(request);
                stream.getOutputStream().flush();
                assertArrayEquals(request, stream.getInputStream().readNBytes(request.length));
                assertTrue(socket.sent.get() > 0);
            });
        }
    }

    private static final class SpinSocket extends KwikDeferredDatagramSocket {
        final            AtomicInteger sent = new AtomicInteger();
        private final    int           bit;
        private final    Version       version;
        private final    Role          sender;
        private volatile Aead          keys;

        final KwikApplicationPacketTrace trace = new KwikApplicationPacketTrace() {
            @Override
            public void secret(String label, byte[] secret) {
                if (label.equals(sender.name() + "ApplicationTrafficSecret: ")) {
                    keys = new Aes128Gcm(version, sender, false, secret, null, new NullLogger());
                }
            }

            @Override
            public void sent(Instant time, List<QuicPacket> packets) {
                var datagram = take();
                if (datagram != null) {
                    try {
                        for (var packet : packets) {
                            if (packet instanceof ShortHeaderPacket && packet.getFrames().stream().anyMatch(StreamFrame.class::isInstance)) {
                                setSpinBit(datagram, packet);
                                SpinSocket.this.sent.incrementAndGet();
                            }
                        }
                        forward(datagram);
                    } catch (Exception failure) {
                        throw new AssertionError("unable to authenticate the test spin bit", failure);
                    }
                }
                super.sent(time, packets);
            }
        };

        SpinSocket(int spin, QuicVersion version, Role sender) throws IOException {
            super(false);
            this.bit = spin << 5;
            this.version = Version.of(version);
            this.sender = sender;
        }

        private volatile boolean armed;

        void arm() {
            armed = true;
        }

        @Override
        protected boolean shouldDefer(DatagramPacket packet) {
            return armed;
        }

        private void setSpinBit(DatagramPacket datagram, QuicPacket packet) throws Exception {
            assertNotNull(keys);
            byte[] wire = datagram.getData();
            int end = datagram.getOffset() + datagram.getLength();
            int start = end - packet.getSize();
            int packetNumber = start + 1 + packet.getDestinationConnectionId().length;
            int sample = packetNumber + 4;
            byte[] mask = keys.createHeaderProtectionMask(Arrays.copyOfRange(wire, sample, sample + 16));
            int flags = (wire[start] ^ (mask[0] & 0x1f)) & 0xff;
            int width = 1 + (flags & 3);
            int payload = packetNumber + width;
            byte[] header = Arrays.copyOfRange(wire, start, payload);
            header[0] = (byte) flags;
            for (int i = 0; i < width; i++) {
                header[packetNumber - start + i] ^= mask[i + 1];
            }
            byte[] nonce = keys.getIv().clone();
            long number = packet.getPacketNumber();
            for (int i = 0; i < Long.BYTES; i++) {
                nonce[nonce.length - 1 - i] ^= (byte) (number >>> (8 * i));
            }
            byte[] clear = keys.aeadDecrypt(header, Arrays.copyOfRange(wire, payload, end), nonce);
            header[0] = (byte) ((flags & ~0x20) | bit);
            byte[] ciphertext = keys.aeadEncrypt(header, clear, nonce);
            System.arraycopy(ciphertext, 0, wire, payload, ciphertext.length);
            byte[] newMask = keys.createHeaderProtectionMask(Arrays.copyOfRange(wire, sample, sample + 16));
            wire[start] = (byte) (header[0] ^ (newMask[0] & 0x1f));
            for (int i = 0; i < width; i++) {
                wire[packetNumber + i] = (byte) (header[packetNumber - start + i] ^ newMask[i + 1]);
            }
        }
    }

    private static class WideStreamFrame extends StreamFrame {
        WideStreamFrame(int id, int offset, byte[] data) {
            super(id, offset, data, false);
        }

        @Override
        public int getFrameLength() {
            return 15 + getLength();
        }

        @Override
        public void serialize(ByteBuffer buffer) {
            buffer.put((byte) 0x0e);
            buffer.putShort((short) (0x4000 | getStreamId()));
            buffer.putInt(0x80000000 | (int) getOffset());
            buffer.putLong(0xc000000000000000L | getLength());
            buffer.put(getStreamData());
        }
    }

    private static final class Trace extends KwikApplicationPacketTrace {
        // Kwik reports the unprotected additional data before authenticating, then reports the parsed packet on the same thread.
        final ThreadLocal<byte[]> header = new ThreadLocal<>();
        final Map<Long, Integer>  widths = new ConcurrentHashMap<>();

        @Override
        public void encrypted(String message, byte[] bytes) {
            if ("Frame header".equals(message))
                header.set(bytes);
        }

        @Override
        public void received(Instant time, int datagram, QuicPacket packet) {
            byte[] bytes = header.get();
            header.remove();
            if (packet instanceof ShortHeaderPacket && bytes != null && (bytes[0] & 0x80) == 0) {
                int width = 1 + (bytes[0] & 3);
                if (bytes.length == 1 + packet.getDestinationConnectionId().length + width) {
                    long number = 0;
                    for (int i = bytes.length - width; i < bytes.length; i++)
                        number = (number << 8) | (bytes[i] & 0xff);
                    if (number == packet.getPacketNumber())
                        widths.put(number, width);
                }
            }
            super.received(time, datagram, packet);
        }
    }
}
