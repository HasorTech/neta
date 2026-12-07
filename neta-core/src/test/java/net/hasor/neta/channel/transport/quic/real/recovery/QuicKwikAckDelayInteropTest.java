/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.recovery;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.DatagramPacket;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.*;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.channel.transport.quic.QuicTlsTestSupport;
import net.hasor.neta.channel.transport.quic.real.KwikDeferredDatagramSocket;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.channel.transport.quic.real.handshake.KwikTransportPeer;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.string.StringDuplex;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.agent15.extension.Extension;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.frame.AckFrame;
import tech.kwik.core.frame.PingFrame;
import tech.kwik.core.generic.InvalidIntegerEncodingException;
import tech.kwik.core.generic.VariableLengthInteger;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.impl.Version;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import tech.kwik.core.server.ApplicationProtocolConnection;
import tech.kwik.core.server.ServerConnector;
import tech.kwik.core.tls.QuicTransportParametersExtension;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class QuicKwikAckDelayInteropTest {
    @ParameterizedTest
    @CsvSource({ "false,V1,200", "false,V2,200", "true,V1,200", "true,V2,200", "false,V1,25", "false,V2,25", "true,V1,25", "true,V2,25", "false,V1,", "false,V2,", "true,V1,", "true,V2," })
    void delayedApplicationAcksAdjustSmoothedRtt(boolean netaServer, QuicVersion version, Integer limit) throws Exception {
        var manager = new NetManager();
        var connected = new CompletableFuture<QuicChannel>();
        var settings = KwikEndpoints.config(version, netaServer).setStreamMode(QuicChannelMode.STREAM);
        var exponent = limit == null ? 3 : 7;
        try (var socket = new DelaySocket()) {
            var trace = new Trace(exponent, Version.of(version), socket);
            QuicClientConnection client = null;
            ServerConnector server = null;
            try {
                QuicConnection peer;
                QuicChannel channel;
                if (netaServer) {
                    var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                        if (ctx.getChannel() instanceof QuicStreamChannel stream) {
                            ctx.addLast(new QuicMessageByteBufDuplex());
                            ctx.addLastDecoder(new LineBasedFrameHandler());
                            ctx.addLast(new StringDuplex());
                            stream.subscribe(event -> {
                                if (event.getData() instanceof String text)
                                    stream.sendData(text + "\n");
                            });
                        }
                    }, settings);
                    KwikEndpoints.onConnection(listener, connected::complete);
                    client = KwikEndpoints.client(listener.getListenPort(), version).socketFactory(dst -> socket).logger(trace).build();
                    KwikTransportPeer.configureClientHelloExtensions(client, extensions -> extensions.replaceAll(item -> item instanceof QuicTransportParametersExtension tp ? encode(tp, limit) : item));
                    client.connect();
                    channel = connected.get(5, TimeUnit.SECONDS);
                    peer = client;
                } else {
                    var accepted = new CompletableFuture<QuicConnection>();
                    server = KwikTransportPeer.openWithTransportEncoding(socket, version, tp -> encode(tp, limit), trace);
                    server.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, connection) -> {
                        accepted.complete(connection);
                        return new ApplicationProtocolConnection() {
                        };
                    });
                    server.start();
                    channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), ctx -> {
                    }, settings).get(5, TimeUnit.SECONDS);
                    peer = accepted.get(5, TimeUnit.SECONDS);
                }
                trace.peer = (QuicConnectionImpl) peer;
                for (int i = 0; i < 3; i++)
                    channel.ping(2000).get(3, TimeUnit.SECONDS);
                if (limit == null) {
                    verifyLocalWait(channel, (QuicConnectionImpl) peer, trace);
                    socket.holdMillis = 8;
                    channel.ping(2000).get(3, TimeUnit.SECONDS);
                    var sample = trace.small.get(3, TimeUnit.SECONDS);
                    assertEquals(sample.units << 3, QuicTlsTestSupport.peerAckDelayMicros(channel, sample.payload));
                }
                socket.holdMillis = 112;
                int delayed = 0;
                var samples = new java.util.ArrayList<String>(10);
                double predicted = channel.getQuicMonitor().getSmoothedRttMs();
                boolean verifySmoothing = Integer.valueOf(200).equals(limit);
                for (int i = 0; i < 10; i++) {
                    long raw = channel.ping(2000).get(3, TimeUnit.SECONDS);
                    long minimum = QuicTlsTestSupport.minimumRtt(channel);
                    samples.add(raw + "/" + minimum + "/" + channel.getQuicMonitor().getSmoothedRttMs());
                    if (verifySmoothing) {
                        long adjusted = raw - 112 >= minimum ? raw - 112 : raw;
                        predicted = (7 * predicted + adjusted) / 8;
                    }
                    if (raw >= 95)
                        delayed++;
                }
                assertTrue(delayed >= 8, "delayed PINGs=" + delayed);
                if (verifySmoothing) {
                    assertEquals(predicted, channel.getQuicMonitor().getSmoothedRttMs(), 2.0, "raw/min/smoothed RTT in milliseconds " + samples);
                }
                var sample = trace.large.get(3, TimeUnit.SECONDS);
                long wireMicros = sample.units << exponent;
                assertTrue(wireMicros >= 95_000 && wireMicros <= 200_000);
                assertEquals(Math.min(wireMicros, (limit == null ? 25 : limit) * 1000L), QuicTlsTestSupport.peerAckDelayMicros(channel, sample.payload));
                if (netaServer) {
                    socket.holdMillis = 0;
                    byte[] request = "quic-peer\n".getBytes(US_ASCII);
                    var stream = peer.createStream(true);
                    stream.getOutputStream().write(request);
                    stream.getOutputStream().flush();
                    assertArrayEquals(request, stream.getInputStream().readNBytes(request.length));
                }
            } finally {
                socket.holdMillis = 0;
                if (client != null)
                    client.close();
                if (server != null)
                    server.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    private static Extension encode(QuicTransportParametersExtension extension, Integer limit) {
        var fields = ByteBuffer.allocate(8);
        if (limit != null) {
            fields.put(new byte[] { 10, 1, 7, 11, (byte) VariableLengthInteger.bytesNeeded(limit) });
            VariableLengthInteger.encode(limit, fields);
        }
        return KwikTransportPeer.replaceTransportParameters(extension, id -> id == 10 || id == 11, Arrays.copyOf(fields.array(), fields.position()));
    }

    private static void verifyLocalWait(QuicChannel channel, QuicConnectionImpl peer, Trace trace) throws Exception {
        long before = channel.getQuicMonitor().getSmoothedRttMs();
        var handlingFirst = new CompletableFuture<Long>();
        var release = new CountDownLatch(1);
        trace.socket.setDeferred(true);
        try {
            trace.pings = new LinkedBlockingQueue<>(32);
            var first = channel.ping(3000);
            long firstNumber = trace.awaitApplicationPing(channel);
            first.onCompleted(done -> {
                handlingFirst.complete(System.nanoTime());
                try {
                    release.await(3, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            long start = System.nanoTime();
            var measured = channel.ping(3000);
            long secondNumber = trace.awaitApplicationPing(channel);
            assertFalse(first.isDone());
            assertFalse(measured.isDone());
            // Both ACK frames share one authenticated packet and therefore one ingress timestamp.
            var prefix = new AckFrame(firstNumber);
            var combined = new AckFrame(secondNumber) {
                public int getFrameLength() {
                    return prefix.getFrameLength() + super.getFrameLength();
                }

                public void serialize(ByteBuffer buffer) {
                    prefix.serialize(buffer);
                    super.serialize(buffer);
                }
            };
            trace.combined = combined;
            peer.send(combined, ignored -> {
            }, true);
            long arrivedBy = handlingFirst.get(2, TimeUnit.SECONDS);
            Thread.sleep(180);
            assertFalse(measured.isDone());
            release.countDown();
            long rtt = measured.get(2, TimeUnit.SECONDS);
            assertTrue(rtt <= TimeUnit.NANOSECONDS.toMillis(arrivedBy - start) + 1, "PING " + secondNumber + " RTT includes time spent processing the preceding ACK: " + rtt);
            assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) - rtt >= 120);
            assertTrue(channel.getQuicMonitor().getSmoothedRttMs() <= Math.max(before, Math.max(first.get(), rtt)) + 2);
        } finally {
            release.countDown();
            trace.pings = null;
            trace.socket.setDeferred(false);
        }
    }

    private static class DelaySocket extends KwikDeferredDatagramSocket {
        private final    ScheduledExecutorService delivery = Executors.newSingleThreadScheduledExecutor();
        volatile         int                      holdMillis;
        private volatile IOException              failure;

        DelaySocket() throws IOException {
            super(false);
        }

        @Override
        protected boolean shouldDefer(DatagramPacket datagram) {
            return (isDeferred() || holdMillis > 0) && (datagram.getData()[datagram.getOffset()] & 0x80) == 0;
        }

        void deliver(DatagramPacket packet, int ackDelay) throws IOException {
            if (failure != null) {
                throw failure;
            }
            if (ackDelay == 0) {
                forward(packet);
                return;
            }
            // Independent propagation delay for each authenticated ACK datagram.
            delivery.schedule(() -> {
                try {
                    forward(packet);
                } catch (IOException e) {
                    if (!isClosed()) {
                        failure = e;
                    }
                }
            }, ackDelay + 25L, TimeUnit.MILLISECONDS);
        }

        @Override
        public void close() {
            delivery.shutdownNow();
            super.close();
        }
    }

    private static final class PeerAck extends AckFrame {
        final int                     holdMillis;
        final CompletableFuture<Void> sent = new CompletableFuture<>();

        PeerAck(Version version, AckFrame ack, int exponent, int holdMillis) {
            // Kwik encodes in units of 8 microseconds. Rescale its millisecond input for the offered exponent.
            super(version, ack.getAcknowledgedRanges(), (ack.getAckDelay() + holdMillis) >> (exponent - 3));
            this.holdMillis = holdMillis;
        }
    }

    private static final class Sample {
        final byte[] payload;
        final long   units;

        Sample(AckFrame ack) throws InvalidIntegerEncodingException {
            var bytes = ByteBuffer.allocate(ack.getFrameLength());
            ack.serialize(bytes);
            payload = Arrays.copyOfRange(bytes.array(), 1, bytes.position());
            bytes = ByteBuffer.wrap(payload);
            VariableLengthInteger.parseLong(bytes);
            units = VariableLengthInteger.parseLong(bytes);
        }
    }

    private static final class Trace extends NullLogger {
        final         CompletableFuture<Sample> small = new CompletableFuture<>();
        final         CompletableFuture<Sample> large = new CompletableFuture<>();
        private final int                       exponent;

        private final    Version                   version;
        private final    DelaySocket               socket;
        private volatile QuicConnectionImpl        peer;
        private volatile AckFrame                  combined;
        volatile         LinkedBlockingQueue<Long> pings;

        long awaitApplicationPing(QuicChannel channel) throws Exception {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            while (true) {
                Long number = pings.poll(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
                assertNotNull(number, "Kwik did not receive the outstanding application PING");
                if (QuicTlsTestSupport.hasPendingPing(channel, number)) {
                    return number;
                }
            }
        }

        @Override
        public void received(Instant time, int datagram, QuicPacket packet) {
            var queue = this.pings;
            if (!(packet instanceof ShortHeaderPacket) || packet.getFrames().stream().noneMatch(PingFrame.class::isInstance)) {
                return;
            }
            if (queue != null) {
                queue.add(packet.getPacketNumber());
            } else if (peer != null && socket.holdMillis > 0) {
                var ack = new PeerAck(version, new AckFrame(packet.getPacketNumber()), exponent, socket.holdMillis);
                peer.send(ack, lost -> {
                }, true);
                // Queue the timed response before Kwik schedules its ordinary ACK.
                ack.sent.orTimeout(2, TimeUnit.SECONDS).join();
            }
        }

        Trace(int exponent, Version version, DelaySocket socket) {
            this.version = version;
            this.socket = socket;
            this.exponent = exponent;
        }

        @Override
        public void sent(Instant time, List<QuicPacket> packets) {
            var held = socket.take();
            if (held != null) {
                var frames = packets.stream().flatMap(p -> p.getFrames().stream()).toList();
                var reply = frames.stream().filter(PeerAck.class::isInstance).map(PeerAck.class::cast).findFirst();
                if (frames.stream().noneMatch(f -> f == combined) && (socket.isDeferred() || reply.isEmpty())) {
                    return;
                }
                try {
                    socket.deliver(held, reply.map(ack -> ack.holdMillis).orElse(0));
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
            for (var packet : packets) {
                if (!(packet instanceof ShortHeaderPacket))
                    continue;
                for (var frame : packet.getFrames()) {
                    if (frame instanceof PeerAck ack) {
                        ack.sent.complete(null);
                        try {
                            var sample = new Sample(ack);
                            long micros = sample.units << exponent;
                            if (micros > 0 && micros < 25_000)
                                small.complete(sample);
                            if (ack.holdMillis == 112 && micros >= 95_000)
                                large.complete(sample);
                        } catch (InvalidIntegerEncodingException invalid) {
                            throw new IllegalStateException(invalid);
                        }
                    }
                }
            }
        }
    }
}
