/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.*;
import okhttp3.Headers;
import okhttp3.internal.http.StatusLine;
import okhttp3.internal.http1.HeadersReader;
import okhttp3.internal.http2.*;
import okio.*;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "transport={0}", quoteTextArguments = false)
@MethodSource("parameters")
public class ServletHttp2HeaderLimitInteropTest {
    private static ServletInteropTls tls;
    private final  String            transport;

    public static Collection<Object[]> parameters() {
        return List.of(new Object[] { "TCP" }, new Object[] { "H2C" }, new Object[] { "TLSv1.2" }, new Object[] { "TLSv1.3" });
    }

    public ServletHttp2HeaderLimitInteropTest(String transport) {
        this.transport = transport;
    }

    @BeforeAll
    public static void prepareTrust() throws Exception {
        tls = ServletInteropTls.create();
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void configuredLimitIsAdvertisedWithoutChangingOtherSettings() throws Exception {
        for (int limit : new int[] { 512, 16384 }) {
            try (Peer peer = new Peer(limit)) {
                assertEquals(limit, peer.settings.getMaxHeaderListSize(-1));
                assertEquals(4096, peer.settings.getHeaderTableSize() < 0 ? 4096 : peer.settings.getHeaderTableSize());
                assertEquals(100, peer.settings.getMaxConcurrentStreams());
                assertEquals(65535, peer.settings.getInitialWindowSize());
                assertEquals(1, peer.settings.get(8));

                peer.exchange(1, fields(0));
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void exactAndSmallerRequestsPreserveFollowingExchanges() throws Exception {
        for (int limit : new int[] { 512, 16384 }) {
            try (Peer peer = new Peer(limit)) {
                peer.exchange(1, fields(limit - 1));
                peer.exchange(3, fields(limit));

                peer.exchange(5, fields(0));

                assertEquals(3, peer.completed.get());
                assertNull(peer.goaway);
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void oneByteOverLimitClosesBeforeServletDispatch() throws Exception {
        try (Peer peer = new Peer(512)) {
            peer.exchange(1, fields(0));

            peer.writeHeaders(true, 3, fields(513));
            peer.writer.flush();

            peer.assertRejected(3);
            assertEquals(1, peer.accepted.get());
            assertEquals(1, peer.completed.get());
        }
        try (Peer successor = new Peer(512)) {
            successor.exchange(1, fields(512));
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void configuredLimitAlsoAppliesToTrailers() throws Exception {
        for (boolean oversized : new boolean[] { false, true }) {
            try (Peer peer = new Peer(512)) {
                peer.writeHeaders(false, 1, fields(0));

                List<Header> trailers = List.of(new Header("x-trailer", "t".repeat((oversized ? 513 : 512) - 32 - 9)));
                assertEquals(oversized ? 513 : 512, size(trailers));
                peer.writeHeaders(true, 1, trailers);
                peer.writer.flush();

                if (oversized) {
                    peer.assertRejected(1);
                    assertEquals(0, peer.completed.get());
                } else {
                    peer.assertResponse(1, "0|dictionary-value");
                    peer.exchange(3, fields(512));
                    assertEquals(2, peer.completed.get());
                }
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void defaultOriginReceivesAnEightThousandOctetRequestTarget() throws Exception {
        String prefix = "/long/";
        String query = "literal=%2f+%20&end=";
        String target = prefix + "x".repeat(7999 - prefix.length() - query.length()) + "?" + query;
        try (Peer peer = new Peer(new NetaHttpServer().http2(true))) {
            List<Header> longRequest = List.of(new Header(":method", "GET"), new Header(":scheme", transport.startsWith("TLS") ? "https" : "http"), new Header(":authority", "localhost"), new Header(":path", target));
            assertEquals(8000, longRequest.get(3).value.size());
            assertTrue(size(longRequest) <= peer.settings.getMaxHeaderListSize(-1));

            peer.writeHeaders(true, 1, longRequest);
            peer.writer.flush();
            peer.assertResponse(1, target);
            peer.exchange(3, fields(0));
            assertEquals(2, peer.completed.get());
        }
    }

    private List<Header> fields(int size) {
        List<Header> fields = new ArrayList<>(List.of(new Header(":method", "GET"), new Header(":scheme", this.transport.startsWith("TLS") ? "https" : "http"), new Header(":authority", "localhost"), new Header(":path", "/inspect"), new Header("x-shared", "dictionary-value")));
        if (size > 0) {
            int count = size - size(fields) - 32 - 7;
            assertTrue(count >= 0);
            fields.add(new Header("x-exact", "v".repeat(count)));
            assertEquals(size, size(fields));
        }
        return fields;
    }

    private static int size(List<Header> fields) {
        return fields.stream().mapToInt(field -> field.name.size() + field.value.size() + 32).sum();
    }

    private final class Peer implements AutoCloseable, Http2Reader.Handler {
        private final NetaHttpServer             server;
        private final AtomicInteger              accepted  = new AtomicInteger();
        private final AtomicInteger              completed = new AtomicInteger();
        private final Map<Integer, List<Header>> headers   = new HashMap<>();
        private final Map<Integer, Buffer>       bodies    = new HashMap<>();
        private final Set<Integer>               ended     = new HashSet<>();
        private       Socket                     socket;
        private final Http2Reader                reader;
        private final Http2Writer                writer;
        private       Settings                   settings;
        private       ErrorCode                  goaway;
        private       int                        streamOffset;

        private Peer(int limit) throws Exception {
            this(new NetaHttpServer().http2(true).maxHeaderSize(limit));
        }

        private Peer(NetaHttpServer server) throws Exception {
            this.server = server;
            this.server.addServlet("/*", new HttpServlet() {
                @Override
                protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                    accepted.incrementAndGet();
                    request.getBody();
                    if (StringUtils.startsWith(request.getRequestURI(), "/long/")) {
                        response.write(request.getRequestURI());
                    } else {
                        String value = request.getHeader("x-exact");
                        response.write((value == null ? 0 : value.length()) + "|" + request.getHeader("x-shared"));
                    }
                    completed.incrementAndGet();
                }
            });

            boolean secure = transport.startsWith("TLS");
            try {
                if (secure) {
                    SslConfig config = new SslConfig();
                    config.setSslContext(tls.server);
                    config.setProtocols(new String[] { transport });
                    this.server.ssl(config);
                }

                NetListen listen = ServletTestTransport.start(this.server, secure);

                this.socket = new Socket();
                this.socket.connect(new InetSocketAddress("localhost", listen.getListenPort()), 5000);
                this.socket.setSoTimeout(5000);
                if (secure) {
                    SSLSocket encrypted = (SSLSocket) tls.client.getSocketFactory().createSocket(this.socket, "localhost", listen.getListenPort(), true);
                    this.socket = encrypted;
                    SSLParameters parameters = encrypted.getSSLParameters();
                    parameters.setProtocols(new String[] { transport });
                    parameters.setApplicationProtocols(new String[] { "h2" });
                    parameters.setEndpointIdentificationAlgorithm("HTTPS");
                    encrypted.setSSLParameters(parameters);
                    encrypted.startHandshake();

                    assertEquals(transport, encrypted.getSession().getProtocol());
                    assertEquals("h2", encrypted.getApplicationProtocol());
                }
                BufferedSource source = Okio.buffer(Okio.source(this.socket));
                BufferedSink sink = Okio.buffer(Okio.sink(this.socket));
                boolean upgrade = StringUtils.equals(transport, "H2C");

                if (upgrade) {
                    String settings = new Buffer().writeShort(Settings.ENABLE_PUSH).writeInt(0).readByteString().base64Url();
                    sink.writeUtf8("GET /inspect HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade, HTTP2-Settings\r\n" + "Upgrade: h2c\r\nHTTP2-Settings: " + settings + "\r\nx-shared: dictionary-value\r\n\r\n");
                    sink.flush();
                    HeadersReader upgradeReader = new HeadersReader(source);
                    assertEquals(101, StatusLine.Companion.parse(upgradeReader.readLine()).code);
                    Headers headers = upgradeReader.readHeaders();
                    assertEquals("h2c", headers.get("Upgrade"));
                }

                this.reader = new Http2Reader(source, true);
                this.writer = new Http2Writer(sink, true);
                this.writer.connectionPreface();
                this.writer.settings(new Settings().set(Settings.ENABLE_PUSH, 0));
                this.writer.flush();
                readUntil(() -> this.settings != null);

                if (upgrade) {
                    assertResponse(1, "0|dictionary-value");
                    this.headers.clear();
                    this.bodies.clear();
                    this.ended.clear();
                    this.accepted.set(0);
                    this.completed.set(0);
                    this.streamOffset = 2;
                }
            } catch (Exception | Error failure) {
                try {
                    close();
                } catch (Exception cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }

        private void exchange(int stream, List<Header> fields) throws IOException {
            int length = fields.stream().filter(field -> StringUtils.equals(field.name.utf8(), "x-exact")).mapToInt(field -> field.value.size()).findFirst().orElse(0);
            writeHeaders(true, stream, fields);
            this.writer.flush();
            assertResponse(stream, length + "|dictionary-value");
        }

        private void writeHeaders(boolean end, int stream, List<Header> fields) throws IOException {
            this.writer.headers(end, stream + this.streamOffset, fields);
        }

        private void assertResponse(int stream, String expected) throws IOException {
            readUntil(() -> this.ended.contains(stream) || this.goaway != null);
            assertNull(this.goaway, "valid request closed the connection");
            assertTrue(this.headers.get(stream).stream().anyMatch(field -> StringUtils.equals(field.name.utf8(), ":status") && StringUtils.equals(field.value.utf8(), "200")));
            assertEquals(expected, this.bodies.getOrDefault(stream, new Buffer()).readUtf8());
        }

        private void assertRejected(int stream) throws IOException {
            readUntil(() -> this.goaway != null || this.ended.contains(stream));
            assertEquals(ErrorCode.ENHANCE_YOUR_CALM, this.goaway, "header budget must reject explicitly");
            assertFalse(this.headers.containsKey(stream), "rejected request received a response");

            while (this.reader.nextFrame(false, this)) {
            }
        }

        private void readUntil(BooleanSupplier ready) throws IOException {
            for (int count = 0; !ready.getAsBoolean(); count++) {
                assertTrue(count < 100, "excessive control frames");
                assertTrue(this.reader.nextFrame(false, this), "unexpected native EOF");
            }
        }

        @Override
        public void data(boolean end, int stream, BufferedSource source, int length) throws IOException {
            stream -= this.streamOffset;
            this.bodies.computeIfAbsent(stream, ignored -> new Buffer()).write(source.readByteArray(length));
            if (end) {
                this.ended.add(stream);
            }
        }

        @Override
        public void headers(boolean end, int stream, int associated, List<Header> fields) {
            stream -= this.streamOffset;
            this.headers.put(stream, fields);
            if (end) {
                this.ended.add(stream);
            }
        }

        @Override
        public void settings(boolean clear, Settings settings) {
            this.settings = settings;
            try {
                this.writer.applyAndAckSettings(settings);
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        }

        @Override
        public void goAway(int last, ErrorCode code, ByteString debug) {
            this.goaway = code;
        }

        @Override
        public void rstStream(int stream, ErrorCode code) {
            fail("unexpected reset: " + stream + ": " + code);
        }

        @Override
        public void ping(boolean ack, int first, int second) {
            if (!ack) {
                try {
                    this.writer.ping(true, first, second);
                } catch (IOException failure) {
                    throw new UncheckedIOException(failure);
                }
            }
        }

        @Override
        public void ackSettings() {
        }

        @Override
        public void windowUpdate(int stream, long increment) {
        }

        @Override
        public void priority(int stream, int dependency, int weight, boolean exclusive) {
        }

        @Override
        public void pushPromise(int stream, int promised, List<Header> fields) {
            fail("unexpected push");
        }

        @Override
        public void alternateService(int stream, String origin, ByteString protocol, String host, int port, long age) {
            fail("unexpected alternative service");
        }

        @Override
        public void close() throws Exception {
            try {
                if (this.socket != null) {
                    this.socket.close();
                }
            } finally {
                this.server.stop();
            }
        }
    }
}
