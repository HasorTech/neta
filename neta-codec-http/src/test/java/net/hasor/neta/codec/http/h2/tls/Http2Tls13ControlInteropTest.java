/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.tls;
import java.io.*;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.PrivateKey;
import java.security.SecureRandom;
import java.security.cert.X509Certificate;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLException;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.h2.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.*;
import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.bouncycastle.tls.*;
import org.bouncycastle.tls.crypto.TlsCryptoParameters;
import org.bouncycastle.tls.crypto.impl.jcajce.JcaDefaultTlsCredentialedSigner;
import org.bouncycastle.tls.crypto.impl.jcajce.JcaTlsCrypto;
import org.bouncycastle.tls.crypto.impl.jcajce.JcaTlsCryptoProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "netaServer={0},oneSlot={1},raw={2},separate={3}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2Tls13ControlInteropTest {
    private static final byte[] PREFACE = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".getBytes(StandardCharsets.US_ASCII);

    public static Collection<Object[]> parameters() {
        List<Object[]> values = new ArrayList<>();
        for (boolean server : new boolean[] { false, true }) {
            for (boolean oneSlot : new boolean[] { false, true }) {
                for (boolean raw : new boolean[] { false, true }) {
                    for (boolean separate : new boolean[] { false, true }) {
                        values.add(new Object[] { server, oneSlot, raw, separate });
                    }
                }
            }
        }

        return values;
    }

    private final boolean netaServer;
    private final boolean oneSlot;
    private final boolean raw;
    private final boolean separate;

    public Http2Tls13ControlInteropTest(boolean netaServer, boolean oneSlot, boolean raw, boolean separate) {
        this.netaServer = netaServer;
        this.oneSlot = oneSlot;
        this.raw = raw;
        this.separate = separate;
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void idleUpdateBurstIsAppliedBeforeTheNextHttpReply() throws Exception {
        try (Exchange peer = new Exchange()) {
            peer.trace.clear();
            for (int update = 0; update < 3; update++) {
                peer.update.send(true);
                peer.flush();
                peer.awaitCiphertextConsumption();
            }
            // RFC 8446 permits a silent endpoint to coalesce requested updates until its next write.
            peer.ping(2);
            assertEquals("key:0", peer.trace.get(0), peer.trace.toString());
            long replies = peer.trace.stream().filter(value -> StringUtils.equals("key:0", value)).count();
            assertTrue(replies >= 1 && replies <= 3, "one to three replies expected: " + peer.trace);
            assertFalse(peer.trace.contains("key:1"), peer.trace.toString());
            peer.ping(3);
            peer.assertHealthy();
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void requestedUpdatePrecedesTheNextApplicationRecord() throws Exception {
        try (Exchange peer = new Exchange()) {
            peer.trace.clear();
            peer.update.send(true);
            // Queue the PING with the KeyUpdate so one native write can carry both TLS records.
            peer.queueFrame(6, 0, ByteBuffer.allocate(8).putLong(2).array());
            peer.flush();
            peer.awaitPong(2);

            assertEquals("key:0", peer.trace.get(0), "TLS reply must precede the PING response");
            assertTrue(peer.trace.contains("application"), peer.trace.toString());
            assertEquals(1, peer.trace.stream().filter(value -> StringUtils.equals("key:0", value)).count());
            peer.ping(3);
            peer.assertHealthy();
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unrequestedUpdateDoesNotCauseAnUpdateLoop() throws Exception {
        try (Exchange peer = new Exchange()) {
            peer.trace.clear();
            peer.update.send(false);
            peer.flush();
            peer.ping(2);
            peer.ping(3);

            assertFalse(peer.trace.stream().anyMatch(value -> value.startsWith("key:")), peer.trace.toString());
            peer.assertHealthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void everyCiphertextSplitPreservesKeyUpdateAndReplyOrder() throws Exception {
        try (Exchange peer = new Exchange()) {
            int recordLength = 0;
            for (int split = 1; recordLength == 0 || split < recordLength; split++) {
                peer.trace.clear();
                peer.update.send(true);
                byte[] record = new byte[peer.protocol.getAvailableOutputBytes()];
                assertEquals(record.length, peer.protocol.readOutput(record, 0, record.length));
                assertEquals(record.length, 5 + ((record[3] & 255) << 8 | record[4] & 255), "one complete encrypted TLS record");
                if (recordLength == 0) {
                    recordLength = record.length;
                }
                assertEquals(recordLength, record.length);
                peer.writeCiphertext(record, 0, split);
                peer.awaitCiphertextConsumption();
                peer.assertHealthy();
                peer.writeCiphertext(record, split, record.length - split);
                peer.awaitCiphertextConsumption();
                peer.ping(split + 1);

                assertEquals("key:0", peer.trace.get(0), "split=" + split + ": " + peer.trace);
                assertEquals(1, peer.trace.stream().filter(value -> StringUtils.equals("key:0", value)).count());
            }
            peer.assertHealthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void sessionTicketsRespectDirectionAndPreserveFirstAndSubsequentPings() throws Exception {
        try (Exchange peer = new Exchange(false, false)) {
            if (netaServer) {
                ((PeerClient) peer.protocol).sessionTicket(0);
                peer.flush();
                assertFatalAlert(peer, AlertDescription.unexpected_message);
                return;
            }

            PeerServer server = (PeerServer) peer.protocol;
            for (int nonce = 0; nonce < 3; nonce++)
                server.sessionTicket(nonce);
            peer.queueFrame(6, 0, ByteBuffer.allocate(8).putLong(1).array());
            peer.flush();
            peer.awaitPong(1);
            peer.assertHealthy();

            int recordLength = 0;
            for (int split = 1; recordLength == 0 || split < recordLength; split++) {
                server.sessionTicket(split + 3);
                byte[] record = new byte[peer.protocol.getAvailableOutputBytes()];
                assertEquals(record.length, peer.protocol.readOutput(record, 0, record.length));
                assertEquals(record.length, 5 + ((record[3] & 255) << 8 | record[4] & 255), "one encrypted ticket record");
                if (recordLength == 0) {
                    recordLength = record.length;
                }
                assertEquals(recordLength, record.length);
                peer.writeCiphertext(record, 0, split);
                peer.awaitCiphertextConsumption();
                peer.assertHealthy();
                peer.writeCiphertext(record, split, record.length - split);
                peer.ping(split + 1);
            }

            peer.assertHealthy();
            assertTrue(peer.channel.findProtoContext(SslContext.class).isReady());
            assertFalse(peer.channel.isClose());
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void initialCertificateRequestStillAllowsHttp2() throws Exception {
        try (Exchange peer = new Exchange(true)) {
            assertEquals(1, peer.initialAuthRequests.get(), "independent peer must observe the initial authentication exchange");
            peer.ping(2);
            peer.assertHealthy();
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void postHandshakeCertificateRequestTriggersUnexpectedMessageAlert() throws Exception {
        try (Exchange peer = new Exchange()) {
            rejectPostHandshakeAuth(peer);
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void fatalAlertClosesWithoutWaitingForBlockedApplicationOutput() throws Exception {
        try (Exchange peer = new Exchange()) {
            peer.blockApplicationOutput = true;
            if (raw) {
                peer.channel.sendData(new Http2Frame(6, 0, 0, new byte[8]));
            } else {
                peer.channel.fireEvent(Http2PingEvent.class, new Http2PingEvent(0));
            }
            ByteBuf held = peer.heldOutput.get(5, TimeUnit.SECONDS);
            assertEquals(1, held.refCnt(), "the protocol queue must still own the blocked output");
            held.retain();
            try {
                rejectPostHandshakeAuth(peer);
                assertTrue(peer.blockApplicationOutput, "fatal close must not resume application output");
                assertEquals(1, held.refCnt(), "only the fixture's pin may survive terminal cleanup");
            } finally {
                held.release();
            }
        }
    }

    @FunctionalInterface
    private interface Update {
        void send(boolean requested) throws IOException;
    }

    private void rejectPostHandshakeAuth(Exchange peer) throws Exception {
        if (peer.protocol instanceof PeerServer) {
            ((PeerServer) peer.protocol).requestPostHandshakeAuth();
        } else {
            ((PeerClient) peer.protocol).requestPostHandshakeAuth();
        }
        assertTrue(peer.protocol.getAvailableOutputBytes() > 0, "the peer must emit an encrypted handshake record");
        peer.flush();
        assertFatalAlert(peer, AlertDescription.unexpected_message);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void corruptedApplicationRecordTriggersBadRecordMacAlert() throws Exception {
        try (Exchange peer = new Exchange()) {
            peer.queueFrame(6, 0, new byte[8]);
            byte[] ciphertext = new byte[peer.protocol.getAvailableOutputBytes()];
            assertEquals(ciphertext.length, peer.protocol.readOutput(ciphertext, 0, ciphertext.length));
            assertTrue(ciphertext.length > 5);
            ciphertext[ciphertext.length - 1] ^= 1;
            peer.writeCiphertext(ciphertext, 0, ciphertext.length);
            assertFatalAlert(peer, AlertDescription.bad_record_mac);
        }
    }

    private void assertFatalAlert(Exchange peer, short expected) throws Exception {
        try {
            while (true)
                peer.pump();
        } catch (TlsFatalAlertReceived alert) {
            assertEquals(expected, alert.getAlertDescription());
        } catch (SocketTimeoutException timeout) {
            throw new AssertionError("missing TLS alert; errors=" + peer.errors + "; closed=" + peer.channel.isClose() + "; ready=" + peer.channel.findProtoContext(SslContext.class).isReady(), timeout);
        }
        Throwable failure = peer.failureSignal.get(5, TimeUnit.SECONDS);
        assertInstanceOf(SSLException.class, failure.getCause(), String.valueOf(failure));
        assertEquals(-1, peer.socket.getInputStream().read(), "fatal alert must be followed by native EOF");
        assertTrue(peer.channel.isClose());
        peer.channel.close().get(5, TimeUnit.SECONDS);
        try {
            assertEquals(1, peer.errors.size(), "fatal failure must be published exactly once");
        } catch (AssertionError duplicate) {
            peer.errors.forEach(duplicate::addSuppressed);
            throw duplicate;
        }

        assertFalse(peer.channel.findProtoContext(SslContext.class).isReady());
        assertEquals(1, peer.initial.get());
        assertEquals(0, peer.restarts.get());
    }

    private final class Exchange implements AutoCloseable {
        private final    NetManager                   manager             = new NetManager();
        private final    InteropTls                   tls                 = new InteropTls();
        private final    Queue<Throwable>             errors              = new ConcurrentLinkedQueue<>();
        private final    AtomicInteger                initial             = new AtomicInteger();
        private final    AtomicInteger                restarts            = new AtomicInteger();
        private final    AtomicInteger                goaways             = new AtomicInteger();
        private final    AtomicInteger                initialAuthRequests = new AtomicInteger();
        private final    CompletableFuture<Throwable> failureSignal       = new CompletableFuture<>();
        private final    CompletableFuture<ByteBuf>   heldOutput          = new CompletableFuture<>();
        private volatile boolean                      blockApplicationOutput;
        private final    List<String>                 trace               = new ArrayList<>();
        private final    byte[]                       network             = new byte[32768];
        private final    Object                       receiveProgress     = new Object();
        private          long                         sentCiphertext;
        private          long                         consumedCiphertext;
        private final    Socket                       socket;
        private          NetChannel                   channel;
        private          ServerSocket                 listener;
        private final    TlsProtocol                  protocol;
        private final    Update                       update;
        private final    boolean                      initialAuth;

        private Exchange() throws Exception {
            this(false);
        }

        private Exchange(boolean initialAuth) throws Exception {
            this(initialAuth, true);
        }

        private Exchange(boolean initialAuth, boolean initialPing) throws Exception {
            this.initialAuth = initialAuth;
            try {
                JcaTlsCrypto crypto = new JcaTlsCryptoProvider().setProvider(new BouncyCastleProvider()).create(new SecureRandom());
                X509Certificate certificate;
                PrivateKey key;
                try (InputStream cert = getClass().getResourceAsStream("/ssl/interop-localhost.crt"); InputStream pem = getClass().getResourceAsStream("/ssl/interop-localhost.key")) {
                    certificate = SslUtils.toX509Certificates(cert)[0];
                    key = SslUtils.toPrivateKey(pem, null);
                }
                if (netaServer) {
                    NetListen bound = manager.bind(new InetSocketAddress("127.0.0.1", 0), this::initialize, TcpProvider.newConfig());
                    socket = new Socket("127.0.0.1", bound.getListenPort());
                    PeerClient client = new PeerClient(trace);
                    protocol = client;
                    update = client::update;
                    byte[] pinned = certificate.getEncoded();
                    client.connect(new DefaultTlsClient(crypto) {
                        @Override
                        protected int[] getSupportedCipherSuites() {
                            return new int[] { CipherSuite.TLS_AES_128_GCM_SHA256 };
                        }

                        @Override
                        public ProtocolVersion[] getProtocolVersions() {
                            return new ProtocolVersion[] { ProtocolVersion.TLSv13 };
                        }

                        @Override
                        protected Vector<ProtocolName> getProtocolNames() {
                            return h2();
                        }

                        @Override
                        public TlsAuthentication getAuthentication() {
                            return new TlsAuthentication() {
                                @Override
                                public void notifyServerCertificate(TlsServerCertificate serverCertificate) throws IOException {
                                    // Exact loopback leaf pin, not a trust-all peer.
                                    assertArrayEquals(pinned, serverCertificate.getCertificate().getCertificateAt(0).getEncoded());
                                }

                                @Override
                                public TlsCredentials getClientCredentials(CertificateRequest request) {
                                    assertEquals(0, request.getCertificateRequestContext().length);
                                    initialAuthRequests.incrementAndGet();
                                    return null;
                                }
                            };
                        }
                    });
                } else {
                    listener = new ServerSocket(0, 1, java.net.InetAddress.getLoopbackAddress());
                    listener.setSoTimeout(5000);
                    manager.connectSync(new InetSocketAddress("localhost", listener.getLocalPort()), this::initialize, TcpProvider.newConfig());
                    socket = listener.accept();
                    PeerServer server = new PeerServer(trace);
                    protocol = server;
                    update = server::update;
                    Certificate chain = new Certificate(new byte[0], new CertificateEntry[] { new CertificateEntry(crypto.createCertificate(certificate.getEncoded()), null) });
                    server.accept(new DefaultTlsServer(crypto) {
                        @Override
                        protected int[] getSupportedCipherSuites() {
                            return new int[] { CipherSuite.TLS_AES_128_GCM_SHA256 };
                        }

                        @Override
                        public ProtocolVersion[] getProtocolVersions() {
                            return new ProtocolVersion[] { ProtocolVersion.TLSv13 };
                        }

                        @Override
                        protected Vector<ProtocolName> getProtocolNames() {
                            return h2();
                        }

                        @Override
                        public CertificateRequest getCertificateRequest() throws IOException {
                            return initialAuth ? certificateRequest(new byte[0]) : null;
                        }

                        @Override
                        public void notifyClientCertificate(Certificate certificate) {
                            assertTrue(certificate.isEmpty(), "the fixture client has no client identity");
                            initialAuthRequests.incrementAndGet();
                        }

                        @Override
                        public TlsCredentials getCredentials() {
                            return new JcaDefaultTlsCredentialedSigner(new TlsCryptoParameters(context), crypto, key, chain, SignatureAndHashAlgorithm.rsa_pss_rsae_sha256);
                        }
                    });
                }
                socket.setSoTimeout(5000);
                socket.setTcpNoDelay(true);
                flush();
                while (!protocol.isConnected())
                    pump();
                SecurityParameters negotiated = protocol instanceof PeerClient ? ((PeerClient) protocol).negotiated() : ((PeerServer) protocol).negotiated();
                assertEquals(ProtocolVersion.TLSv13, negotiated.getNegotiatedVersion());
                assertEquals(ProtocolName.HTTP_2_TLS, negotiated.getApplicationProtocol());
                if (netaServer) {
                    protocol.writeApplicationData(PREFACE, 0, PREFACE.length);
                }
                queueFrame(4, 0, new byte[0]);
                flush();
                if (!netaServer) {
                    assertArrayEquals(PREFACE, read(PREFACE.length));
                }
                if (initialPing) {
                    ping(1);
                }
                trace.clear();
            } catch (Exception | Error failure) {
                try {
                    close();
                } catch (Exception cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }

        private void initialize(ProtoBuildContext stack) {
            channel = (NetChannel) stack.getChannel();
            stack.getChannel().subscribe(payload -> payload.getError() != null, SubscribeMode.SYNC, payload -> {
                errors.add(payload.getError());
                failureSignal.complete(payload.getError());
            });
            ProtoConfig limits = new ProtoConfig();
            if (oneSlot) {
                limits.setRcvSlotSize(1);
                limits.setSndSlotSize(1);
            }
            SslConfig ssl = tls.netaConfig(netaServer, "h2");
            ssl.setProtocols(new String[] { "TLSv1.3" });
            if (netaServer && initialAuth) {
                ssl.setClientAuth(SslClientAuth.OPTIONAL);
            }
            if (!netaServer) {
                ssl.setPeerHost("localhost");
                ssl.setEndpointAlgorithm("HTTPS");
            }
            stack.addLast("ssl", limits, new SslDuplex(ssl) {
                @Override
                public ProtoStatus onMessage(ProtoContext context, boolean receive, ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<ByteBuf> rcvDown, ProtoRcvQueue<ByteBuf> sndUp, ProtoSndQueue<ByteBuf> sndDown) throws IOException {
                    long before = receive ? queuedBytes(rcvUp) : 0;
                    ProtoStatus status = super.onMessage(context, receive, rcvUp, rcvDown, sndUp, sndDown);
                    if (receive) {
                        synchronized (receiveProgress) {
                            consumedCiphertext += before - queuedBytes(rcvUp);
                            receiveProgress.notifyAll();
                        }
                    }
                    return status;
                }

                @Override
                public boolean onEvent(ProtoContext context, SoEvent event, boolean receive) throws Throwable {
                    if (event.getData() instanceof SslHandshakeEvent start && ((SslHandshakeEvent) event.getData()).isStart()) {
                        (start.isInitial() ? initial : restarts).incrementAndGet();
                    }
                    return super.onEvent(context, event, receive);
                }
            });
            stack.addLastEncoder("application-output", limits, (ProtoHandler<ByteBuf, ByteBuf>) (context, src, dst) -> {
                if (blockApplicationOutput) {
                    if (src.hasMore()) {
                        heldOutput.complete(src.peekMessage());
                    }
                    return ProtoStatus.Next;
                }

                while (src.hasMore() && dst.hasSlot())
                    dst.offerMessage(src.takeMessage());

                return ProtoStatus.Next;
            });
            if (separate) {
                stack.addLastDecoder("frames-in", limits, new Http2FrameDecoder(netaServer));
                stack.addLastEncoder("frames-out", limits, new Http2FrameEncoder());
            } else {
                stack.addLast("frames", limits, new Http2FrameDuplex(netaServer));
            }
            if (!raw) {
                stack.addLast("objects", limits, new Http2ObjectDuplex(netaServer));
            }
            stack.addLastDecoder("application", limits, new ProtoHandler<Object, Object>() {
                @Override
                public void onActive(ProtoContext context) {
                    if (raw) {
                        if (!netaServer) {
                            context.sendData(new Http2Frame(-1, 0, 0, PREFACE));
                        }
                        context.sendData(Http2Frame.settings(0, new byte[0]));
                    } else {
                        context.flush();
                    }
                }

                @Override
                public boolean onEvent(ProtoContext context, SoEvent event) {
                    if (event.getData() instanceof Http2GoawayEvent) {
                        goaways.incrementAndGet();
                    }
                    return true;
                }

                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Object> src, ProtoSndQueue<Object> dst) {
                    while (src.hasMore()) {
                        Object message = src.takeMessage();
                        if (raw) {
                            Http2Frame frame = (Http2Frame) message;
                            if (frame.type() == 4 && frame.flags() == 0) {
                                context.sendData(Http2Frame.settings(1, new byte[0]));
                            } else if (frame.type() == 6 && frame.flags() == 0) {
                                context.sendData(new Http2Frame(6, 1, 0, Arrays.copyOfRange(frame.payload(), frame.payloadOffset(), frame.payloadOffset() + frame.payloadLength())));
                            }
                        }
                    }
                    return ProtoStatus.Next;
                }
            });
        }

        private void queueFrame(int type, int flags, byte[] payload) throws IOException {
            byte[] frame = ByteBuffer.allocate(9 + payload.length).put((byte) 0).put((byte) 0).put((byte) payload.length).put((byte) type).put((byte) flags).putInt(0).put(payload).array();
            protocol.writeApplicationData(frame, 0, frame.length);
        }

        private void ping(long token) throws IOException {
            queueFrame(6, 0, ByteBuffer.allocate(8).putLong(token).array());
            flush();
            awaitPong(token);
        }

        private void awaitPong(long token) throws IOException {
            for (int frames = 0; frames < 32; frames++) {
                byte[] head = read(9);
                int length = (head[0] & 255) << 16 | (head[1] & 255) << 8 | head[2] & 255;
                assertTrue(length <= 16384, "unexpected frame length " + length);
                byte[] payload = read(length);
                if (head[3] == 6) {
                    assertEquals(1, head[4]);
                    assertEquals(0, ByteBuffer.wrap(head, 5, 4).getInt());
                    assertArrayEquals(ByteBuffer.allocate(8).putLong(token).array(), payload);
                    return;
                }

                assertTrue(head[3] == 4 || head[3] == 8, "unexpected frame type " + head[3]);
                if (head[3] == 4 && head[4] == 0) {
                    queueFrame(4, 1, new byte[0]);
                    flush();
                }
            }
            fail("too many frames before PING reply");
        }

        private byte[] read(int size) throws IOException {
            byte[] bytes = new byte[size];
            int offset = 0;

            while (offset < size) {
                if (protocol.getAvailableInputBytes() == 0) {
                    pump();
                }
                offset += protocol.readInput(bytes, offset, size - offset);
            }

            return bytes;
        }

        private void pump() throws IOException {
            int length = socket.getInputStream().read(network);
            if (length < 0) {
                throw new EOFException("peer closed; Neta errors=" + errors);
            }

            protocol.offerInput(network, 0, length);
            flush();
        }

        private void flush() throws IOException {
            while (protocol.getAvailableOutputBytes() > 0) {
                int length = protocol.readOutput(network, 0, network.length);
                writeCiphertext(network, 0, length);
            }
            socket.getOutputStream().flush();
        }

        private void writeCiphertext(byte[] bytes, int offset, int length) throws IOException {
            socket.getOutputStream().write(bytes, offset, length);
            socket.getOutputStream().flush();
            sentCiphertext += length;
        }

        private void awaitCiphertextConsumption() throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            synchronized (receiveProgress) {
                while (consumedCiphertext < sentCiphertext) {
                    long remaining = deadline - System.nanoTime();
                    assertTrue(remaining > 0, "TLS input stalled; errors=" + errors);
                    TimeUnit.NANOSECONDS.timedWait(receiveProgress, remaining);
                }
            }
        }

        private void assertHealthy() {
            assertTrue(errors.isEmpty(), errors.toString());
            assertEquals(1, initial.get());
            assertEquals(0, restarts.get());
            assertEquals(0, goaways.get());
            assertFalse(protocol.isClosed());
        }

        @Override
        public void close() throws Exception {
            try {
                if (socket != null) {
                    socket.close();
                }
            } finally {
                try {
                    if (listener != null) {
                        listener.close();
                    }
                } finally {
                    manager.shutdown();
                }
            }
        }
    }

    private static Vector<ProtocolName> h2() {
        Vector<ProtocolName> protocols = new Vector<>();
        protocols.add(ProtocolName.HTTP_2_TLS);
        return protocols;
    }

    private static long queuedBytes(ProtoRcvQueue<ByteBuf> queue) {
        long size = 0;
        for (ByteBuf buffer : queue.peekMessage(-1))
            size += buffer.readableBytes();

        return size;
    }

    private static CertificateRequest certificateRequest(byte[] context) throws IOException {
        Vector<SignatureAndHashAlgorithm> signatures = new Vector<>();
        signatures.add(SignatureAndHashAlgorithm.rsa_pss_rsae_sha256);
        return new CertificateRequest(context, signatures, null, null);
    }

    private static byte[] postHandshakeRequest(TlsContext context) throws IOException {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        certificateRequest(new byte[] { 1 }).encode(context, body);
        ByteArrayOutputStream message = new ByteArrayOutputStream();
        TlsUtils.writeUint8(HandshakeType.certificate_request, message);
        TlsUtils.writeUint24(body.size(), message);
        body.writeTo(message);
        return message.toByteArray();
    }

    private static byte[] sessionTicketMessage(int nonce) throws IOException {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        SecureRandom random = new SecureRandom();
        TlsUtils.writeUint32(60, body);
        TlsUtils.writeUint32(random.nextInt() & 0xffffffffL, body);
        TlsUtils.writeOpaque8(ByteBuffer.allocate(4).putInt(nonce).array(), body);
        byte[] ticket = new byte[16];
        random.nextBytes(ticket);
        TlsUtils.writeOpaque16(ticket, body);
        // A private-use extension must be ignored without disturbing the following HTTP record.
        ByteArrayOutputStream extensions = new ByteArrayOutputStream();
        TlsUtils.writeUint16(0xff02, extensions);
        TlsUtils.writeOpaque16(new byte[] { 1, 2, 3 }, extensions);
        TlsUtils.writeOpaque16(extensions.toByteArray(), body);
        ByteArrayOutputStream message = new ByteArrayOutputStream();
        TlsUtils.writeUint8(HandshakeType.new_session_ticket, message);
        TlsUtils.writeUint24(body.size(), message);
        body.writeTo(message);
        return message.toByteArray();
    }

    private static class PeerClient extends TlsClientProtocol {
        private final List<String> trace;

        private PeerClient(List<String> trace) {
            this.trace = trace;
        }

        private void update(boolean requested) throws IOException {
            send13KeyUpdate(requested);
        }

        private SecurityParameters negotiated() {
            return getContext().getSecurityParametersConnection();
        }

        private void sessionTicket(int nonce) throws IOException {
            byte[] message = sessionTicketMessage(nonce);
            safeWriteRecord(ContentType.handshake, message, 0, message.length);
        }

        private void requestPostHandshakeAuth() throws IOException {
            byte[] message = postHandshakeRequest(getContext());
            safeWriteRecord(ContentType.handshake, message, 0, message.length);
        }

        @Override
        protected void receive13KeyUpdate(ByteArrayInputStream input) throws IOException {
            byte[] message = input.readAllBytes();
            super.receive13KeyUpdate(new ByteArrayInputStream(message));
            trace.add("key:" + (message[0] & 255));
        }

        @Override
        protected void processRecord(short type, byte[] bytes, int offset, int length) throws IOException {
            super.processRecord(type, bytes, offset, length);
            if (type == ContentType.application_data && length > 0) {
                trace.add("application");
            }
        }
    }

    private static class PeerServer extends TlsServerProtocol {
        private final List<String> trace;

        private PeerServer(List<String> trace) {
            this.trace = trace;
        }

        private void update(boolean requested) throws IOException {
            send13KeyUpdate(requested);
        }

        private SecurityParameters negotiated() {
            return getContext().getSecurityParametersConnection();
        }

        private void sessionTicket(int nonce) throws IOException {
            byte[] message = sessionTicketMessage(nonce);
            safeWriteRecord(ContentType.handshake, message, 0, message.length);
        }

        private void requestPostHandshakeAuth() throws IOException {
            byte[] message = postHandshakeRequest(getContext());
            safeWriteRecord(ContentType.handshake, message, 0, message.length);
        }

        @Override
        protected void receive13KeyUpdate(ByteArrayInputStream input) throws IOException {
            byte[] message = input.readAllBytes();
            super.receive13KeyUpdate(new ByteArrayInputStream(message));
            trace.add("key:" + (message[0] & 255));
        }

        @Override
        protected void processRecord(short type, byte[] bytes, int offset, int length) throws IOException {
            super.processRecord(type, bytes, offset, length);
            if (type == ContentType.application_data && length > 0) {
                trace.add("application");
            }
        }
    }
}
