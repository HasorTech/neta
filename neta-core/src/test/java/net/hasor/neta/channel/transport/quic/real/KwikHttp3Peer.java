/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic.real;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.time.Instant;
import java.util.BitSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection;
import tech.kwik.core.QuicSessionTicket;
import tech.kwik.core.QuicStream;
import tech.kwik.core.frame.StreamFrame;
import tech.kwik.core.impl.QuicClientConnectionImpl;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import tech.kwik.core.packet.ZeroRttPacket;
import tech.kwik.qpack.Decoder;
import tech.kwik.qpack.Encoder;
import static org.junit.jupiter.api.Assertions.*;

public final class KwikHttp3Peer {
    public interface Confirmation {
        void accept(String path) throws Exception;
    }

    public static void exchange(int port, QuicConnection.QuicVersion wireVersion, X509Certificate certificate, boolean compatible, boolean echo, Confirmation confirmed) throws Exception {
        var trust = KeyStore.getInstance("PKCS12");
        trust.load(null, null);
        trust.setCertificateEntry("localhost", certificate);
        EarlyTicket ticket = null;
        for (String path : List.of("/first", "/early", "/reuse")) {
            String target = echo ? path : "/";
            byte[] request = request(target, path);
            var wire = new EarlyStreamLog(request);
            var builder = QuicClientConnection.newBuilder().host("localhost").preferIPv4().port(port).version(wireVersion).applicationProtocol("h3").customTrustStore(trust).connectTimeout(Duration.ofSeconds(5)).logger(wire);
            if (ticket != null) {
                builder.sessionTicket(ticket.sessionTicket);
            }
            var peer = builder.build();
            try {
                tech.kwik.core.QuicStream stream = null;
                if (ticket == null) {
                    peer.connect();
                } else {
                    var streams = ticket.connect(peer, request);
                    stream = streams.get(0);
                    wire.verify();
                    boolean accepted = path.equals("/early");
                    assertEquals(accepted && compatible, ((QuicClientConnectionImpl) peer).getEarlyDataStatus() == QuicClientConnectionImpl.EarlyDataStatus.Accepted);
                    assertEquals(accepted, peer.getServerCertificateChain().isEmpty(), "a full handshake sends a Certificate");
                }
                assertEquals(wireVersion, peer.getQuicVersion());
                var control = peer.createStream(false);
                control.getOutputStream().write(new byte[] { 0, 4, 0 }); // Control stream, empty SETTINGS.
                control.getOutputStream().flush();
                if (ticket == null) {
                    stream = peer.createStream(true);
                    stream.getOutputStream().write(request);
                    stream.getOutputStream().close();
                    ticket = awaitEarlyTicket(peer);
                }
                if (echo) {
                    verifyResponse(stream.getInputStream(), path);
                }
                confirmed.accept(path);
            } finally {
                peer.close();
            }
        }
    }

    public static EarlyTicket awaitEarlyTicket(QuicClientConnection peer) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (peer.getNewSessionTickets().isEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertFalse(peer.getNewSessionTickets().isEmpty());
        var ticket = peer.getNewSessionTickets().get(0);
        assertEquals(0xffffffffL, ticket.getTlsSessionTicket().getEarlyDataMaxSize());
        return new EarlyTicket(ticket);
    }

    public static final class EarlyTicket {
        // Agent15 computes the wire age from the wall clock. Leave 1 second for a host clock step
        // between the rebase and ClientHello serialization, within Neta's 10-second freshness window.
        private static final long CLIENT_CLOCK_MARGIN_MS = 1_000;

        public final  QuicSessionTicket sessionTicket;
        private final long              receivedAtNanos = System.nanoTime();

        private EarlyTicket(QuicSessionTicket ticket) {
            this.sessionTicket = ticket;
        }

        public List<QuicStream> connect(QuicClientConnection peer, byte[] request) throws Exception {
            long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - this.receivedAtNanos);
            this.sessionTicket.getTlsSessionTicket().getTicketCreationDate().setTime(System.currentTimeMillis() - elapsed - CLIENT_CLOCK_MARGIN_MS);
            return peer.connect(List.of(new QuicClientConnection.StreamEarlyData(request, true)));
        }
    }

    public static byte[] request(String target, String path) {
        var encoded = Encoder.newBuilder().build().compressHeaders(List.of(Map.entry(":method", "GET"), Map.entry(":scheme", "https"), Map.entry(":authority", "localhost"), Map.entry(":path", target)));
        encoded.flip();
        byte[] headers = new byte[encoded.remaining()];
        encoded.get(headers);
        byte[] body = ("payload:" + path).getBytes(StandardCharsets.US_ASCII);
        var frames = new ByteArrayOutputStream();
        frames.write(1);
        frames.write(headers.length);
        frames.writeBytes(headers);
        frames.write(0);
        frames.write(body.length);
        frames.writeBytes(body);
        return frames.toByteArray();
    }

    private static void verifyResponse(InputStream stream, String path) throws Exception {
        var decoder = Decoder.newBuilder().build();
        assertEquals(1, stream.read());
        byte[] headers = stream.readNBytes(stream.read());
        assertTrue(decoder.decodeStream(new ByteArrayInputStream(headers)).contains(Map.entry(":status", "200")));
        assertEquals(0, stream.read());
        var body = new ByteArrayInputStream(stream.readNBytes(stream.read()));
        var echoed = decoder.decodeStream(new ByteArrayInputStream(body.readNBytes(body.read())));
        assertTrue(echoed.contains(Map.entry(":method", "GET")));
        assertTrue(echoed.contains(Map.entry(":path", path)));
        assertEquals("payload:" + path, new String(body.readAllBytes(), StandardCharsets.US_ASCII));
        assertEquals(-1, stream.read());
    }

    public static final class EarlyStreamLog extends NullLogger {
        private final byte[]                  observed;
        private final byte[]                  expected;
        private final BitSet                  covered       = new BitSet();
        private final BitSet                  retransmitted = new BitSet();
        private final CompletableFuture<Long> earlyFin      = new CompletableFuture<>();

        public EarlyStreamLog(byte[] request) {
            expected = request;
            observed = new byte[request.length];
        }

        @Override
        public synchronized void sent(Instant time, List<QuicPacket> packets) {
            for (var packet : packets) {
                if (packet instanceof ShortHeaderPacket) {
                    for (var frame : packet.getFrames()) {
                        if (frame instanceof StreamFrame stream && stream.getStreamId() == 0) {
                            int offset = Math.toIntExact(stream.getOffset());
                            retransmitted.set(offset, offset + stream.getLength());
                        }
                    }
                }
                if (packet instanceof ZeroRttPacket) {
                    for (var frame : packet.getFrames()) {
                        if (frame instanceof StreamFrame stream && stream.getStreamId() == 0) {
                            int offset = Math.toIntExact(stream.getOffset());
                            System.arraycopy(stream.getStreamData(), 0, observed, offset, stream.getLength());
                            covered.set(offset, offset + stream.getLength());
                            if (stream.isFinal()) {
                                earlyFin.complete(stream.getUpToOffset());
                            }
                        }
                    }
                }
            }
        }

        public synchronized void verifyRetransmission() {
            assertTrue(retransmitted.nextClearBit(0) >= expected.length, "Kwik resent the rejected request at 1-RTT");
        }

        public void verify() throws Exception {
            long finOffset;
            try {
                finOffset = earlyFin.get(2, TimeUnit.SECONDS);
            } catch (TimeoutException failure) {
                synchronized (this) {
                    throw new AssertionError("Kwik did not report 0-RTT FIN for " + covered.cardinality() + " of " + expected.length + " early bytes, replayed bytes " + retransmitted.cardinality(), failure);
                }
            }
            synchronized (this) {
                assertEquals(expected.length, finOffset, "0-RTT FIN offset");
                assertEquals(expected.length, covered.cardinality(), "0-RTT request bytes");
                assertArrayEquals(expected, observed);
            }
        }
    }
}
