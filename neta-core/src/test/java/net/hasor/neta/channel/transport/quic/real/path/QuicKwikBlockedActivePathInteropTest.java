/*
 * Copyright 2008-2009 the original author or authors. Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.path;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketException;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.QuicPathTestSupport;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.string.StringDuplex;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.frame.PathChallengeFrame;
import tech.kwik.core.frame.PathResponseFrame;
import tech.kwik.core.impl.QuicClientConnectionImpl;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class QuicKwikBlockedActivePathInteropTest {
    @ParameterizedTest
    @EnumSource(value = QuicVersion.class, names = { "V1", "V2" })
    void respondsOnOldPathWhileActivePathIsBlocked(QuicVersion version) throws Exception {
        var manager = new NetManager();
        var connected = new CompletableFuture<QuicChannel>();
        var trace = new ChallengeTrace();
        try (var original = new GatedSocket(); var rebound = new GatedSocket()) {
            var settings = KwikEndpoints.config(version, true).setStreamMode(QuicChannelMode.STREAM);
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), context -> {
                if (context.getChannel() instanceof QuicStreamChannel stream) {
                    context.addLast(new QuicMessageByteBufDuplex());
                    context.addLastDecoder(new LineBasedFrameHandler());
                    context.addLast(new StringDuplex());
                    stream.subscribe(event -> stream.sendData(event.getData() + "\n"));
                }
            }, settings);
            KwikEndpoints.onConnection(listener, connected::complete);
            var socketCount = new AtomicInteger();
            var peer = (QuicClientConnectionImpl) KwikEndpoints.client(listener.getListenPort(), version).socketFactory(destination -> socketCount.getAndIncrement() == 0 ? original : rebound).logger(trace).build();
            try {
                peer.connect();
                var channel = connected.get(5, TimeUnit.SECONDS);
                channel.ping(3000).get(4, TimeUnit.SECONDS);
                assertEquals(original.getLocalSocketAddress(), channel.getRemoteAddr());

                peer.addLocalAddress(null);
                original.sendFrom = rebound;

                var stream = peer.createStream(true);
                byte[] message = "rebound\n".getBytes(US_ASCII);
                stream.getOutputStream().write(message);
                stream.getOutputStream().flush();
                assertArrayEquals(message, stream.getInputStream().readNBytes(message.length));
                assertEquals(rebound.getLocalSocketAddress(), channel.getRemoteAddr());

                rebound.discard = true;
                original.sendFrom = null;
                QuicPathTestSupport.blockActivePathWithQueuedChallenge(channel);
                trace.capture = true;
                byte[] token = new byte[8];
                new java.security.SecureRandom().nextBytes(token);
                peer.send(new PathChallengeFrame(tech.kwik.core.impl.Version.of(version), token), ignored -> {
                }, true);
                assertArrayEquals(token, trace.sentChallenge.get(2, TimeUnit.SECONDS));
                long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(1200);
                for (; ; ) {
                    byte[] response = trace.responses.poll(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
                    assertNotNull(response, "original port did not receive the matching PATH_RESPONSE");
                    if (Arrays.equals(token, response)) {
                        break;
                    }
                }
            } finally {
                peer.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    private static final class ChallengeTrace extends NullLogger {
        volatile boolean                     capture;
        final    CompletableFuture<byte[]>   sentChallenge = new CompletableFuture<>();
        final    LinkedBlockingQueue<byte[]> responses     = new LinkedBlockingQueue<>();

        @Override
        public void sent(Instant time, List<QuicPacket> packets) {
            if (capture) {
                for (var packet : packets) {
                    for (var frame : packet.getFrames()) {
                        if (frame instanceof PathChallengeFrame challenge) {
                            sentChallenge.complete(challenge.getData());
                        }
                    }
                }
            }
        }

        @Override
        public void received(Instant time, int datagram, QuicPacket packet) {
            if (capture) {
                for (var frame : packet.getFrames()) {
                    if (frame instanceof PathResponseFrame response) {
                        responses.add(response.getData());
                    }
                }
            }
        }
    }

    private static final class GatedSocket extends DatagramSocket {
        volatile boolean     discard;
        volatile GatedSocket sendFrom;

        GatedSocket() throws SocketException {
            super(new InetSocketAddress("127.0.0.1", 0));
        }

        @Override
        public void send(DatagramPacket packet) throws IOException {
            GatedSocket source = sendFrom;
            if (source != null) {
                source.send(packet);
            } else if (!discard) {
                super.send(packet);
            }
        }

        @Override
        public void receive(DatagramPacket packet) throws IOException {
            int capacity = packet.getLength();
            do {
                packet.setLength(capacity);
                super.receive(packet);
            } while (discard);
        }
    }
}
