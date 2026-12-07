/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.tls;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.*;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.Http2FrameDecoder;
import net.hasor.neta.codec.http.h2.Http2FrameDuplex;
import net.hasor.neta.codec.http.h2.Http2FrameEncoder;
import net.hasor.neta.codec.http.h2.Http2ObjectDuplex;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslClientAuth;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.HttpURI;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.http2.hpack.HpackDecoder;
import org.eclipse.jetty.http2.hpack.HpackEncoder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "tls={0},splitFrames={1},oneSlot={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2ServerTlsStartupInteropTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> cases = new ArrayList<>();
        for (String tls : new String[] { "TLSv1.2", "TLSv1.3" }) {
            for (boolean frames : new boolean[] { false, true }) {
                for (boolean oneSlot : new boolean[] { false, true })
                    cases.add(new Object[] { tls, frames, oneSlot });
            }
        }

        return cases;
    }

    private final String  version;
    private final boolean splitFrames;
    private final boolean oneSlot;

    public Http2ServerTlsStartupInteropTest(String version, boolean splitFrames, boolean oneSlot) {
        this.version = version;
        this.splitFrames = splitFrames;
        this.oneSlot = oneSlot;
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void initializedObjectsWaitForTlsThenServeRequestsAndSuccessors() throws Exception {
        verifyStartup(false, null);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void initialRequiredClientAuthenticationStillAllowsHttp2() throws Exception {
        verifyStartup(true, null);
    }

    private static final String APPENDIX_A_CIPHER = "TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA";

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void defaultTlsPolicyUsesTheCorrectHttp2Ciphers() throws Exception {
        if (StringUtils.equals("TLSv1.2", version)) {
            verifyStartup(false, "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256");
            verifyDefaultRejection();
            verifyStartup(false, APPENDIX_A_CIPHER, true);
        } else {
            verifyStartup(false, "TLS_AES_128_GCM_SHA256");
        }
    }

    private void verifyDefaultRejection() throws Exception {
        try (Endpoint server = new Endpoint(false); Socket raw = server.connect(); SSLSocket socket = server.encrypt(raw)) {
            socket.setEnabledCipherSuites(new String[] { APPENDIX_A_CIPHER });
            socket.startHandshake();
            assertEquals(APPENDIX_A_CIPHER, socket.getSession().getCipherSuite());
            assertEquals("h2", socket.getApplicationProtocol());
            assertEquals(-1, socket.getInputStream().read(), "no HTTP/2 frames may follow the default policy rejection");
            assertEquals(0, server.requests.get());
            assertTrue(server.failure.get(5, TimeUnit.SECONDS).getMessage().contains(APPENDIX_A_CIPHER));
        }
    }

    private void verifyStartup(boolean mutual, String cipher) throws Exception {
        verifyStartup(mutual, cipher, false);
    }

    private void verifyStartup(boolean mutual, String cipher, boolean explicit) throws Exception {
        try (Endpoint server = new Endpoint(mutual, explicit ? cipher : null); Socket raw = server.connect()) {
            ProtoContext context = server.assertWaiting(raw);
            try (SSLSocket socket = server.encrypt(raw, mutual)) {
                if (cipher != null) {
                    socket.setEnabledCipherSuites(new String[] { cipher });
                }
                socket.startHandshake();
                if (cipher != null) {
                    assertEquals(cipher, socket.getSession().getCipherSuite());
                }
                assertEquals(version, socket.getSession().getProtocol());
                assertEquals("h2", socket.getApplicationProtocol());
                Frame settings = readFrame(socket);
                assertEquals(4, settings.type);
                assertEquals(0, settings.flags);
                assertEquals(0, settings.stream);
                assertEquals(0, settings.payload.length % 6);
                assertTrue(context.context(SslContext.class).isReady());
                if (mutual) {
                    assertTrue(context.context(SslContext.class).getPeerCertificates().length > 0);
                } else {
                    assertThrows(SSLPeerUnverifiedException.class, () -> context.context(SslContext.class).getPeerCertificates());
                }
                socket.getOutputStream().write("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                writeFrame(socket, 4, 0, 0, new byte[0]);
                writeFrame(socket, 4, 1, 0, new byte[0]);
                HpackEncoder encoder = new HpackEncoder();
                HpackDecoder decoder = new HpackDecoder(4096, 8192);
                request(socket, encoder, 1, "/body");
                assertArrayEquals(server.payload, response(socket, decoder, 1));
                request(socket, encoder, 3, "/probe");

                assertArrayEquals("probe".getBytes(StandardCharsets.US_ASCII), response(socket, decoder, 3));
                assertEquals(2, server.requests.get());
                assertTrue(server.errors.isEmpty(), server.errors.toString());
                assertFalse(context.getChannel().isClose());
                assertTrue(waitUntil(() -> server.pins.size() == 2 && server.pins.stream().allMatch(buf -> buf.refCnt() == 1), 3000));
                assertArrayEquals(server.payload, server.pins.get(0).asByteArray());
            }
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closingBeforeClientHelloDoesNotSendAPreface() throws Exception {
        try (Endpoint server = new Endpoint(false); Socket raw = server.connect()) {
            ProtoContext context = server.assertWaiting(raw);
            context.getChannel().closeNow();
            server.closed.get(3, TimeUnit.SECONDS);
            raw.setSoTimeout(3000);

            assertEquals(-1, raw.getInputStream().read());
            assertEquals(1, server.closes.get());
            assertEquals(0, server.requests.get());
            assertTrue(server.pins.isEmpty());
            assertTrue(server.errors.isEmpty(), server.errors.toString());
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void missingRequiredClientCertificateDoesNotDispatchHttp() throws Exception {
        try (Endpoint server = new Endpoint(true); Socket raw = server.connect()) {
            server.assertWaiting(raw);
            try (SSLSocket socket = server.encrypt(raw)) {
                IOException peerFailure = null;
                try {
                    socket.startHandshake();
                    // TLS 1.3 can report peer rejection on the first read, after the client Finished.
                    assertEquals(-1, socket.getInputStream().read(), "Rejected authentication must not send HTTP/2 bytes");
                } catch (IOException failure) {
                    peerFailure = failure;
                }
                Throwable cause = server.failure.get(3, TimeUnit.SECONDS);
                while (cause != null && !(cause instanceof SSLHandshakeException))
                    cause = cause.getCause();
                assertNotNull(cause, "Expected server client-certificate rejection");
                server.closed.get(3, TimeUnit.SECONDS);

                assertEquals(1, server.closes.get());
                assertEquals(1, server.errors.size(), server.errors.toString());
                assertEquals(0, server.requests.get());
                assertTrue(server.pins.isEmpty());
                assertTrue(peerFailure == null || peerFailure instanceof SSLException || peerFailure instanceof SocketException, String.valueOf(peerFailure));
                for (Throwable error = peerFailure; error != null; error = error.getCause()) {
                    assertFalse(error instanceof java.io.InterruptedIOException, "A peer timeout cannot certify authentication rejection");
                }
            }
        }
    }

    private final class Endpoint implements AutoCloseable {
        private final InteropTls                      tls      = new InteropTls();
        private final NetManager                      manager  = new NetManager();
        private final CompletableFuture<ProtoContext> active   = new CompletableFuture<>();
        private final CompletableFuture<Void>         closed   = new CompletableFuture<>();
        private final CompletableFuture<Throwable>    failure  = new CompletableFuture<>();
        private final AtomicInteger                   requests = new AtomicInteger();
        private final AtomicInteger                   closes   = new AtomicInteger();
        private final Queue<Throwable>                errors   = new ConcurrentLinkedQueue<>();
        private final List<ByteBuf>                   pins     = new CopyOnWriteArrayList<>();
        private final byte[]                          payload  = new byte[32768];
        private final int                             port;

        private Endpoint(boolean requireCertificate) throws Exception {
            this(requireCertificate, null);
        }

        private Endpoint(boolean requireCertificate, String cipher) throws Exception {
            for (int i = 0; i < payload.length; i++)
                payload[i] = (byte) (i * 31 + i / 257);
            SslConfig ssl = tls.netaConfig(true, "h2");
            ssl.setProtocols(new String[] { version });
            if (cipher != null) {
                ssl.setCiphers(new String[] { cipher });
            }
            if (requireCertificate) {
                ssl.setClientAuth(SslClientAuth.REQUIRE);
            }
            ProtoConfig limits = new ProtoConfig();
            if (oneSlot) {
                limits.setRcvSlotSize(1);
                limits.setSndSlotSize(1);
            }
            try {
                NetListen listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), stack -> {
                    stack.getChannel().subscribe(event -> event.getError() != null, SubscribeMode.SYNC, event -> {
                        errors.add(event.getError());
                        failure.complete(event.getError());
                    });
                    stack.addLast("ssl", limits, new SslDuplex(ssl));
                    if (splitFrames) {
                        stack.addLastDecoder("frame-in", limits, new Http2FrameDecoder(true));
                        stack.addLastEncoder("frame-out", limits, new Http2FrameEncoder());
                    } else {
                        stack.addLast("frames", limits, new Http2FrameDuplex(true));
                    }
                    stack.addLast("objects", limits, new Http2ObjectDuplex(true));
                    stack.addLastDecoder("aggregate", limits, new HttpRequestAggregator());
                    stack.addLastDecoder("application", limits, new ProtoHandler<FullHttpRequest, Object>() {
                        @Override
                        public void onActive(ProtoContext context) throws Throwable {
                            context.flush();
                            active.complete(context);
                        }

                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpRequest> src, ProtoSndQueue<Object> dst) {
                            while (src.hasMore()) {
                                FullHttpRequest request = src.takeMessage();
                                try {
                                    assertTrue(context.context(SslContext.class).isReady());
                                    assertFalse(request.isBad());
                                    requests.incrementAndGet();
                                    ByteBuf body = ByteBuf.wrap(StringUtils.equals(request.uri(), "/body") ? payload.clone() : "probe".getBytes(StandardCharsets.US_ASCII));
                                    pins.add(body.retain());
                                    FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, body);
                                    response.streamId(request.streamId());
                                    response.addHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(body.readableBytes()));
                                    context.sendData(response);
                                } finally {
                                    request.release();
                                }
                            }
                            return ProtoStatus.Next;
                        }

                        @Override
                        public void onClose(ProtoContext context) {
                            closes.incrementAndGet();
                            closed.complete(null);
                        }
                    });
                }, SoConfig.TCP());
                port = listener.getListenPort();
            } catch (Exception | Error error) {
                manager.shutdown();
                throw error;
            }
        }

        private Socket connect() throws IOException {
            Socket socket = new Socket();
            socket.connect(new InetSocketAddress("127.0.0.1", port), 3000);
            return socket;
        }

        private ProtoContext assertWaiting(Socket raw) throws Exception {
            ProtoContext context = active.get(3, TimeUnit.SECONDS);
            assertFalse(context.context(SslContext.class).isReady());
            assertEquals(0, requests.get());
            raw.setSoTimeout(100);
            assertThrows(SocketTimeoutException.class, () -> raw.getInputStream().read());
            return context;
        }

        private SSLSocket encrypt(Socket raw) throws IOException {
            return encrypt(raw, false);
        }

        private SSLSocket encrypt(Socket raw, boolean mutual) throws IOException {
            SSLSocket socket = (SSLSocket) (mutual ? tls.serverContext : tls.clientContext).getSocketFactory().createSocket(raw, "localhost", port, true);
            socket.setSoTimeout(3000);
            SSLParameters parameters = socket.getSSLParameters();
            parameters.setProtocols(new String[] { version });
            parameters.setApplicationProtocols(new String[] { "h2" });
            parameters.setEndpointIdentificationAlgorithm("HTTPS");
            socket.setSSLParameters(parameters);
            return socket;
        }

        @Override
        public void close() throws IOException {
            try {
                manager.shutdown();
            } finally {
                pins.forEach(ByteBuf::release);
            }
        }
    }

    private static void request(Socket socket, HpackEncoder encoder, int stream, String path) throws Exception {
        ByteBuffer block = ByteBuffer.allocate(4096);
        encoder.encode(block, new MetaData.Request("GET", new HttpURI("https://localhost" + path), org.eclipse.jetty.http.HttpVersion.HTTP_2, new HttpFields()));
        writeFrame(socket, 1, 5, stream, Arrays.copyOf(block.array(), block.position()));
    }

    private static byte[] response(Socket socket, HpackDecoder decoder, int stream) throws Exception {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        boolean headers = false;
        long length = -1;

        for (int i = 0; i < 32; i++) {
            Frame frame = readFrame(socket);
            if (frame.type == 4) {
                assertEquals(0, frame.stream);
                assertEquals(1, frame.flags);
                assertEquals(0, frame.payload.length);
                continue;
            }

            assertEquals(stream, frame.stream);
            if (frame.type == 1) {
                assertFalse(headers);
                assertEquals(4, frame.flags & 4);
                MetaData metadata = decoder.decode(ByteBuffer.wrap(frame.payload));
                assertInstanceOf(MetaData.Response.class, metadata);
                assertEquals(200, ((MetaData.Response) metadata).getStatus());
                length = Long.parseLong(metadata.getFields().get("content-length"));
                headers = true;
            } else {
                assertEquals(0, frame.type);
                assertTrue(headers);
                assertEquals(0, frame.flags & ~1);
                body.write(frame.payload);
            }
            if ((frame.flags & 1) != 0) {
                assertTrue(headers);
                assertEquals(length, body.size());
                return body.toByteArray();
            }
        }
        throw new AssertionError("Response did not complete");
    }

    private static void writeFrame(Socket socket, int type, int flags, int stream, byte[] payload) throws IOException {
        ByteBuffer frame = ByteBuffer.allocate(9 + payload.length);
        frame.put((byte) (payload.length >>> 16)).put((byte) (payload.length >>> 8)).put((byte) payload.length);
        frame.put((byte) type).put((byte) flags).putInt(stream).put(payload);
        socket.getOutputStream().write(frame.array());
        socket.getOutputStream().flush();
    }

    private static Frame readFrame(Socket socket) throws IOException {
        byte[] header = socket.getInputStream().readNBytes(9);
        assertEquals(9, header.length, "Truncated frame header");
        int length = (header[0] & 255) << 16 | (header[1] & 255) << 8 | header[2] & 255;
        assertTrue(length <= 16384, "Frame exceeds the default peer limit");
        byte[] payload = socket.getInputStream().readNBytes(length);
        assertEquals(length, payload.length, "Truncated frame payload");
        return new Frame(header[3] & 255, header[4] & 255, ByteBuffer.wrap(header).getInt(5) & 0x7fffffff, payload);
    }

    private static final class Frame {
        private final int type;
        private final int flags;
        private final int stream;
        private final byte[] payload;

        private Frame(int type, int flags, int stream, byte[] payload) {
            this.type = type;
            this.flags = flags;
            this.stream = stream;
            this.payload = payload;
        }

        public int getType() {
            return this.type;
        }

        public int getFlags() {
            return this.flags;
        }

        public int getStream() {
            return this.stream;
        }

        public byte[] getPayload() {
            return this.payload;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof Frame other
                && this.type == other.type
                && this.flags == other.flags
                && this.stream == other.stream
                && java.util.Objects.equals(this.payload, other.payload);
        }

        @Override
        public int hashCode() {
            int hash = Integer.hashCode(this.type);
            hash = 31 * hash + Integer.hashCode(this.flags);
            hash = 31 * hash + Integer.hashCode(this.stream);
            hash = 31 * hash + java.util.Objects.hashCode(this.payload);
            return hash;
        }

        @Override
        public String toString() {
            return "Frame[type=" + this.type + ", flags=" + this.flags + ", stream=" + this.stream + ", payload=" + this.payload + "]";
        }
    }
}
