/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.message;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.api.ContentResponse;
import org.eclipse.jetty.client.util.BytesContentProvider;
import org.eclipse.jetty.http.BadMessageException;
import org.eclipse.jetty.http.HttpField;
import org.eclipse.jetty.http.HttpParser;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "tls={0}, oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1RequestVersionInteropTest extends AbstractHttpTest {
    private final InteropTls tls;
    private final boolean    oneSlot;

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { false, false }, new Object[] { true, false }, new Object[] { false, true }, new Object[] { true, true });
    }

    public Http1RequestVersionInteropTest(boolean secure, boolean oneSlot) throws Exception {
        this.tls = secure ? new InteropTls() : null;
        this.oneSlot = oneSlot;
    }

    @Test
    public void jettyDoesNotReceiveAnInformationalResponseToHttp10() throws Exception {
        assertRejected("/interim");
    }

    @Test
    public void jettyDoesNotReceiveTransferEncodingForHttp10() throws Exception {
        assertRejected("/chunked");
    }

    @Test
    public void jettyReusesHttp10ConnectionAfterAnEmptyResponse() throws Exception {
        try (NetaServer server = new NetaServer(false); JettyClient client = new JettyClient(server)) {
            ContentResponse empty = client.get(server, "/empty", false);
            assertEquals(200, empty.getStatus());
            assertEquals(org.eclipse.jetty.http.HttpVersion.HTTP_1_0, empty.getVersion());
            assertEquals("0", empty.getHeaders().get("Content-Length"));
            assertEquals(0, empty.getContent().length);

            ContentResponse next = client.get(server, "/fixed", false);
            assertEquals(200, next.getStatus());
            assertEquals("abc", next.getContentAsString());
            assertEquals(1, server.connections.size());
            assertTrue(server.errors.isEmpty(), server.errors.toString());
        }
    }

    @Test
    public void jettyCanMixRequestVersionsOnOnePersistentConnection() throws Exception {
        try (NetaServer server = new NetaServer(false); JettyClient client = new JettyClient(server)) {
            for (int i = 0; i < 6; i++) {
                boolean http11 = i % 2 != 0;
                ContentResponse response = client.get(server, http11 ? "/chunked" : "/fixed", http11);
                assertEquals(200, response.getStatus());
                assertEquals(org.eclipse.jetty.http.HttpVersion.HTTP_1_1, response.getVersion());
                assertEquals("abc", response.getContentAsString());
                assertEquals(http11 ? "chunked" : null, response.getHeaders().get("Transfer-Encoding"));
                assertEquals(http11 ? null : "3", response.getHeaders().get("Content-Length"));
            }
            assertEquals(1, server.connections.size());
            assertTrue(server.errors.isEmpty(), server.errors.toString());
        }
    }

    @Test
    public void jettyParserChecksIgnoredHttp10AndActiveHttp11Expectations() throws Exception {
        for (boolean http11 : new boolean[] { false, true }) {
            try (NetaServer server = new NetaServer(false); WireClient peer = new WireClient(server.port)) {
                String version = http11 ? "HTTP/1.1" : "HTTP/1.0";
                peer.send("POST /fixed " + version + "\r\nHost: localhost\r\nConnection: keep-alive\r\n" + "Expect: 100-continue\r\nContent-Length: 3\r\n\r\n");
                if (http11) {
                    peer.readResponses(1);
                    assertEquals(List.of(100), peer.responses.statuses);
                    assertEquals(List.of(""), peer.responses.bodies);
                }
                peer.send("abc");
                peer.readResponses(http11 ? 2 : 1);

                assertEquals(http11 ? List.of(100, 200) : List.of(200), peer.responses.statuses);
                assertEquals("abc", peer.responses.bodies.get(peer.responses.bodies.size() - 1));
                assertTrue(server.errors.isEmpty(), server.errors.toString());
            }
        }
    }

    @Test
    public void jettyKeepsHttp10ConnectionAfterAutomatic413() throws Exception {
        checkAutomaticResponsePersistence(false, "keep-alive");
    }

    @Test
    public void jettyDoesNotTreatACloseSubstringAsAConnectionOption() throws Exception {
        checkAutomaticResponsePersistence(true, "x-close");
    }

    @Test
    public void duplicateConnectionCloseFinishesTheAutomaticResponseBeforeEof() throws Exception {
        try (NetaServer server = new NetaServer(false, 2); WireClient peer = new WireClient(server.port)) {
            peer.send("POST /fixed HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\nConnection: close\r\nContent-Length: 3\r\n\r\nabc");
            peer.readResponses(1);

            assertEquals(List.of(413), peer.responses.statuses);
            assertEquals(List.of(""), peer.responses.bodies);
            peer.awaitClose();
            assertTrue(server.errors.isEmpty(), server.errors.toString());
        }
    }

    @Test
    public void jettyParserSeesOneStreamed413AndTheFollowingResponse() throws Exception {
        checkRejectedPipeline("Transfer-Encoding: chunked\r\n", "1\r\na\r\n2\r\nbc\r\n0\r\n\r\n", 2, 413);
    }

    @Test
    public void jettyParserSeesOne417AndTheFollowingResponse() throws Exception {
        checkRejectedPipeline("Expect: unsupported\r\nContent-Length: 3\r\n", "abc", 8, 417);
    }

    private void checkRejectedPipeline(String fields, String body, int limit, int status) throws Exception {
        try (NetaServer server = new NetaServer(false, limit); WireClient peer = new WireClient(server.port)) {
            peer.send("POST /reject HTTP/1.1\r\nHost: localhost\r\n" + fields + "\r\n" + body + "GET /fixed HTTP/1.1\r\nHost: localhost\r\n\r\n");
            peer.readResponses(2);

            assertEquals(List.of(status, 200), peer.responses.statuses);
            assertEquals(List.of("", "abc"), peer.responses.bodies);
            assertEquals(1, server.connections.size());
            assertTrue(server.errors.isEmpty(), server.errors.toString());
        }
    }

    private void checkAutomaticResponsePersistence(boolean http11, String connection) throws Exception {
        try (NetaServer server = new NetaServer(false, 2); JettyClient client = new JettyClient(server)) {
            ContentResponse rejected = client.request(server, "/fixed", http11).method("POST").header("Connection", connection).content(new BytesContentProvider("abc".getBytes(StandardCharsets.US_ASCII))).send();
            assertEquals(413, rejected.getStatus());
            assertEquals("", rejected.getContentAsString());
            assertEquals(http11 ? null : "keep-alive", rejected.getHeaders().get("Connection"));
            ContentResponse next = client.get(server, "/fixed", http11);
            assertEquals(200, next.getStatus());
            assertEquals("abc", next.getContentAsString());
            assertEquals(1, server.connections.size(), "connection was not reused");
        }
    }

    private void assertRejected(String path) throws Exception {
        try (NetaServer server = new NetaServer(true); JettyClient client = new JettyClient(server)) {
            try {
                client.get(server, path, false);
                fail("Jetty received a response incompatible with its HTTP/1.0 request");
            } catch (ExecutionException expected) {
                assertNotNull(expected.getCause());
            }
            assertTrue(waitUntil(() -> server.errors.stream().anyMatch(e -> e instanceof HttpProtocolException), 5000), "missing sender protocol error: " + server.errors);
        }
    }

    private final class JettyClient implements AutoCloseable {
        private final HttpClient client;
        private final NetaServer server;

        private JettyClient(NetaServer server) throws Exception {
            this.server = server;
            SslContextFactory.Client ssl = new SslContextFactory.Client();
            if (tls != null) {
                ssl.setSslContext(tls.clientContext);
            }
            this.client = new HttpClient(ssl);
            this.client.setConnectTimeout(5000);
            this.client.setMaxConnectionsPerDestination(1);
            try {
                this.client.start();
            } catch (Exception | Error failure) {
                this.client.stop();
                throw failure;
            }
        }

        private ContentResponse get(NetaServer server, String path, boolean http11) throws Exception {
            return this.request(server, path, http11).header("Connection", "keep-alive").send();
        }

        private org.eclipse.jetty.client.api.Request request(NetaServer server, String path, boolean http11) {
            String uri = (tls == null ? "http" : "https") + "://localhost:" + server.port + path;
            return this.client.newRequest(uri).version(http11 ? org.eclipse.jetty.http.HttpVersion.HTTP_1_1 : org.eclipse.jetty.http.HttpVersion.HTTP_1_0).timeout(5, TimeUnit.SECONDS);
        }

        @Override
        public void close() throws Exception {
            try {
                // Keep the peer's IO threads alive until the server's close alert is sent.
                for (NetChannel channel : this.server.connections) {
                    channel.close().get(5, TimeUnit.SECONDS);
                }
            } finally {
                this.client.stop();
            }
        }
    }

    private final class NetaServer implements AutoCloseable {
        private final NetManager       manager          = new NetManager();
        private final Queue<Throwable> errors           = new ConcurrentLinkedQueue<>();
        private final Set<NetChannel>  connections      = ConcurrentHashMap.newKeySet();
        private final Queue<ByteBuf>   responsePayloads = new ConcurrentLinkedQueue<>();
        private final boolean          expectedError;
        private final int              port;

        private NetaServer(boolean expectedError) throws Exception {
            this(expectedError, AbstractHttpAggregator.DEFAULT_MAX_CONTENT_LENGTH);
        }

        private NetaServer(boolean expectedError, int maxContentLength) throws Exception {
            this.expectedError = expectedError;
            try {
                this.port = this.manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                    if (tls != null) {
                        ctx.addLast("tls", new SslDuplex(tls.netaConfig(true, "http/1.1")));
                    }
                    ProtoConfig limits = new ProtoConfig();
                    if (oneSlot) {
                        limits.setRcvSlotSize(1);
                        limits.setSndSlotSize(1);
                    }
                    ctx.addLast("http", limits, new HttpServerDuplex());
                    ctx.addLastDecoder("aggregate", limits, new HttpRequestAggregator(maxContentLength));
                    ctx.addLastDecoder("respond", new ProtoHandler<FullHttpRequest, Object>() {
                        @Override
                        public void onInit(String name, int size, ProtoContext context) {
                            connections.add((NetChannel) context.getChannel());
                            context.getChannel().subscribe(payload -> !payload.isSuccess(), SubscribeMode.SYNC, payload -> errors.add(payload.getError()));
                        }

                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpRequest> src, ProtoSndQueue<Object> dst) throws Throwable {
                            while (src.hasMore()) {
                                FullHttpRequest request = src.takeMessage();
                                try {
                                    assertFalse(request.isBad());
                                    if (request.method() == HttpMethod.POST) {
                                        assertEquals("abc", request.content().getString(0, request.content().readableBytes(), StandardCharsets.US_ASCII));
                                    }
                                    if (StringUtils.equals(request.uri(), "/interim")) {
                                        context.sendData(new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.CONTINUE));
                                        continue;
                                    }

                                    if (StringUtils.equals(request.uri(), "/empty")) {
                                        FullHttpResponse empty = new DefaultFullHttpResponse(HttpVersion.HTTP_1_0, HttpStatus.OK);
                                        empty.setHeader(HttpHeaderNames.CONNECTION, "keep-alive");
                                        context.sendData(empty);
                                        continue;
                                    }

                                    ByteBuf payload = ascii("abc");
                                    responsePayloads.add(payload.retain());
                                    FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, payload);
                                    response.addHeader(HttpHeaderNames.CONNECTION, "keep-alive");
                                    if (StringUtils.equals(request.uri(), "/chunked")) {
                                        response.addHeader(HttpHeaderNames.TRANSFER_ENCODING, "chunked");
                                    } else {
                                        response.addHeader(HttpHeaderNames.CONTENT_LENGTH, "3");
                                    }
                                    context.sendData(response);
                                } catch (Throwable failure) {
                                    errors.add(failure);
                                    throw failure;
                                } finally {
                                    request.release();
                                }
                            }
                            return ProtoStatus.Next;
                        }
                    });
                }, TcpProvider.newConfig()).getListenPort();
            } catch (Exception | Error failure) {
                this.manager.shutdown();
                throw failure;
            }
        }

        @Override
        public void close() throws IOException {
            this.manager.shutdown();
            int extraReferences = 0;
            ByteBuf payload;
            while ((payload = this.responsePayloads.poll()) != null) {
                extraReferences += Math.abs(payload.refCnt() - 1);
                while (payload.refCnt() > 0)
                    payload.release();
            }
            assertEquals(0, extraReferences, "fixture response body still owned after shutdown");
            if (!this.expectedError) {
                assertTrue(this.errors.isEmpty(), this.errors.toString());
            }
        }
    }

    private final class WireClient implements AutoCloseable {
        private final Socket     socket;
        private final Responses  responses = new Responses();
        private final HttpParser parser    = new HttpParser(this.responses);
        private final byte[]     bytes     = new byte[8192];
        private       ByteBuffer input     = ByteBuffer.allocate(0);

        private WireClient(int port) throws IOException {
            this.socket = tls == null ? new Socket() : tls.clientContext.getSocketFactory().createSocket();
            try {
                this.socket.connect(new InetSocketAddress("localhost", port), 5000);
                this.socket.setSoTimeout(5000);
                if (this.socket instanceof SSLSocket ssl) {
                    SSLParameters parameters = ssl.getSSLParameters();
                    parameters.setEndpointIdentificationAlgorithm("HTTPS");
                    ssl.setSSLParameters(parameters);
                    ssl.startHandshake();
                }
            } catch (IOException | RuntimeException | Error failure) {
                this.socket.close();
                throw failure;
            }
        }

        private void send(String wire) throws IOException {
            this.socket.getOutputStream().write(wire.getBytes(StandardCharsets.US_ASCII));
            this.socket.getOutputStream().flush();
        }

        private void readResponses(int count) throws IOException {
            while (this.responses.statuses.size() < count || this.responses.bodies.size() < count) {
                if (this.parser.isComplete()) {
                    this.parser.reset();
                }
                if (!this.input.hasRemaining()) {
                    int read = this.socket.getInputStream().read(this.bytes);
                    assertTrue(read > 0, "EOF before the expected response");
                    this.input = ByteBuffer.wrap(this.bytes, 0, read);
                }
                this.parser.parseNext(this.input);
            }
        }

        private void awaitClose() throws IOException {
            assertFalse(this.input.hasRemaining(), "bytes followed the terminal response");
            assertEquals(-1, this.socket.getInputStream().read(), "connection remained open");
        }

        @Override
        public void close() throws IOException {
            this.socket.close();
        }
    }

    private static final class Responses implements HttpParser.ResponseHandler {
        private final List<Integer> statuses = new ArrayList<>();
        private final List<String>  bodies   = new ArrayList<>();
        private final StringBuilder body     = new StringBuilder();

        @Override
        public boolean startResponse(org.eclipse.jetty.http.HttpVersion version, int status, String reason) {
            assertEquals(org.eclipse.jetty.http.HttpVersion.HTTP_1_1, version);
            this.statuses.add(status);
            this.body.setLength(0);
            return false;
        }

        @Override
        public boolean content(ByteBuffer content) {
            this.body.append(StandardCharsets.US_ASCII.decode(content));
            return false;
        }

        @Override
        public boolean messageComplete() {
            this.bodies.add(this.body.toString());
            return true;
        }

        @Override
        public boolean headerComplete() {
            return false;
        }

        @Override
        public boolean contentComplete() {
            return false;
        }

        @Override
        public void parsedHeader(HttpField field) {
        }

        @Override
        public void earlyEOF() {
            fail("Jetty reported early EOF");
        }

        @Override
        public void badMessage(BadMessageException failure) {
            throw new AssertionError(failure);
        }

        @Override
        public int getHeaderCacheSize() {
            return 0;
        }
    }
}
