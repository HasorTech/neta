/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.connection;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.api.ContentResponse;
import org.eclipse.jetty.http.BadMessageException;
import org.eclipse.jetty.http.HttpField;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.HttpParser;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "transport={0}, oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1PersistenceInteropTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> cases = new ArrayList<>();
        for (String transport : new String[] { "tcp", "TLSv1.2", "TLSv1.3" }) {
            cases.add(new Object[] { transport, false });
            cases.add(new Object[] { transport, true });
        }

        return cases;
    }

    private final String     transport;
    private final boolean    oneSlot;
    private final InteropTls tls;

    public Http1PersistenceInteropTest(String transport, boolean oneSlot) throws Exception {
        this.transport = transport;
        this.oneSlot = oneSlot;
        this.tls = StringUtils.equals(transport, "tcp") ? null : new InteropTls();
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http10RequestWithoutKeepAliveGetsOneResponseAndEof() throws Exception {
        try (NetaServer server = new NetaServer(true); WireClient peer = new WireClient(server.port)) {
            peer.send("GET /last HTTP/1.0\r\nHost: localhost\r\n\r\nGET /forbidden HTTP/1.1\r\nHost: localhost\r\n\r\n");
            peer.readResponses(1);
            assertEquals(List.of("abc"), peer.messages.bodies);
            peer.awaitClose();
            assertEquals(List.of("/last"), new ArrayList<>(server.seen));
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void duplicateCloseWaitsForItsPipelinedAsynchronousResponse() throws Exception {
        try (NetaServer server = new NetaServer(false); WireClient peer = new WireClient(server.port)) {
            peer.send("GET /first HTTP/1.1\r\nHost: localhost\r\n\r\n" + "GET /last HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\nConnection: CLOSE\r\n\r\n" + "GET /forbidden HTTP/1.1\r\nHost: localhost\r\n\r\n");
            assertTrue(waitUntil(() -> server.seen.size() >= 2, 5000));
            assertFalse(server.channel.isClose(), "closed before application responses");
            assertEquals(List.of("/first", "/last"), new ArrayList<>(server.seen));
            server.respondNext();
            peer.readResponses(1);
            assertFalse(server.channel.isClose(), "closed after an earlier response");
            server.respondNext();
            peer.readResponses(2);
            assertEquals(List.of("abc", "abc"), peer.messages.bodies);
            peer.awaitClose();
            assertEquals(List.of("/first", "/last"), new ArrayList<>(server.seen));
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void serverCloseOptionTerminatesFixedLengthResponseWithoutPeerFin() throws Exception {
        checkServerClose("/server-close");
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http10ResponseWithoutKeepAliveTerminatesWithoutPeerFin() throws Exception {
        checkServerClose("/http10-close");
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void lastContentTerminatesACloseDelimitedResponse() throws Exception {
        checkServerClose("/delimited");
    }

    private void checkServerClose(String path) throws Exception {
        try (NetaServer server = new NetaServer(true); WireClient peer = new WireClient(server.port)) {
            peer.send("GET " + path + " HTTP/1.1\r\nHost: localhost\r\n\r\n");
            peer.readResponses(1);
            assertEquals(List.of("abc"), peer.messages.bodies);
            peer.awaitClose();
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeJettyReusesExplicitHttp10AndDefaultHttp11Persistence() throws Exception {
        try (NetaServer server = new NetaServer(true)) {
            SslContextFactory.Client ssl = new SslContextFactory.Client();
            if (this.tls != null) {
                ssl.setSslContext(this.tls.clientContext);
                ssl.setIncludeProtocols(this.transport);
            }
            HttpClient client = new HttpClient(ssl);
            client.setMaxConnectionsPerDestination(1);
            try {
                client.start();
                for (int i = 0; i < 6; i++) {
                    boolean old = i % 2 == 0;
                    String uri = (this.tls == null ? "http" : "https") + "://localhost:" + server.port + (old ? "/http10-keep" : "/ordinary");
                    org.eclipse.jetty.client.api.Request request = client.newRequest(uri).version(old ? org.eclipse.jetty.http.HttpVersion.HTTP_1_0 : org.eclipse.jetty.http.HttpVersion.HTTP_1_1).timeout(5, TimeUnit.SECONDS);
                    if (old) {
                        request.header("Connection", "keep-alive");
                    }
                    ContentResponse response = request.send();
                    assertEquals(200, response.getStatus());
                    assertEquals("abc", response.getContentAsString());
                    assertEquals(old ? org.eclipse.jetty.http.HttpVersion.HTTP_1_0 : org.eclipse.jetty.http.HttpVersion.HTTP_1_1, response.getVersion());
                }
                assertEquals(1, server.connections.size(), "Jetty did not reuse the physical connection");
            } finally {
                for (NetChannel channel : server.connections) {
                    channel.close().get(5, TimeUnit.SECONDS);
                }
                client.stop();
            }
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void clientClosesAfterReadingThePeersCloseResponse() throws Exception {
        checkClientClose(false, "HTTP/1.1", "Connection: keep-alive\r\nConnection: close\r\n");
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void clientClosesAfterItsOwnCloseRequestEvenWithoutResponseOption() throws Exception {
        checkClientClose(true, "HTTP/1.1", "");
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void clientClosesAfterHttp10ResponseWithoutKeepAlive() throws Exception {
        checkClientClose(false, "HTTP/1.0", "");
    }

    private void checkClientClose(boolean ownClose, String version, String fields) throws Exception {
        NetManager manager = new NetManager();
        ExecutorService worker = Executors.newSingleThreadExecutor();
        Queue<Throwable> errors = new ConcurrentLinkedQueue<>();
        CompletableFuture<byte[]> received = new CompletableFuture<>();
        byte[] expected = new byte[] { 0, (byte) 255, 42 };

        try (ServerSocket listener = this.tls == null ? new ServerSocket() : this.tls.serverContext.getServerSocketFactory().createServerSocket()) {
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            listener.setSoTimeout(5000);
            java.util.concurrent.Future<?> peer = worker.submit(() -> {
                try (Socket socket = listener.accept()) {
                    socket.setSoTimeout(5000);
                    if (socket instanceof SSLSocket ssl) {
                        ssl.setEnabledProtocols(new String[] { this.transport });
                        ssl.startHandshake();
                    }
                    Messages request = new Messages(false);
                    HttpParser parser = new HttpParser((HttpParser.RequestHandler) request);
                    byte[] input = new byte[4096];

                    while (request.bodies.isEmpty()) {
                        int read = socket.getInputStream().read(input);
                        assertTrue(read > 0, "Neta request ended early");
                        ByteBuffer pending = ByteBuffer.wrap(input, 0, read);
                        parser.parseNext(pending);
                        assertFalse(pending.hasRemaining(), "unexpected pipelined request");
                    }

                    assertEquals(List.of("/last"), request.targets);
                    assertEquals(ownClose ? "close" : null, request.headers.get(0).get("Connection"));
                    socket.getOutputStream().write((version + " 200 OK\r\n" + fields + "Content-Length: 3\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
                    socket.getOutputStream().write(expected);
                    socket.getOutputStream().flush();
                    // Keep the peer open so only Neta's protocol policy can produce EOF here.
                    assertEquals(-1, socket.getInputStream().read(), "Neta did not close after the complete response");
                    return null;
                }
            });
            NetChannel channel = manager.connectSync(listener.getLocalSocketAddress(), ctx -> {
                if (this.tls != null) {
                    SslConfig ssl = this.tls.netaConfig(false, "http/1.1");
                    ssl.setProtocols(new String[] { this.transport });
                    ssl.setPeerHost("localhost");
                    ssl.setEndpointAlgorithm("HTTPS");
                    ctx.addLast("tls", limits(), new SslDuplex(ssl));
                }

                ctx.addLast("http", limits(), new HttpClientDuplex());
                ctx.addLastDecoder("aggregate", limits(), new HttpResponseAggregator());
                ctx.addLastDecoder("collect", new ProtoHandler<FullHttpResponse, Object>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpResponse> src, ProtoSndQueue<Object> dst) {
                        while (src.hasMore()) {
                            FullHttpResponse response = src.takeMessage();
                            try {
                                assertFalse(response.isBad());
                                assertEquals(200, response.status().code());
                                byte[] bytes = new byte[response.content().readableBytes()];
                                response.content().getBytes(0, bytes);
                                received.complete(bytes);
                            } finally {
                                response.release();
                            }
                        }
                        return ProtoStatus.Next;
                    }
                });
            }, TcpProvider.newConfig());
            channel.subscribe(p -> !p.isSuccess(), SubscribeMode.SYNC, p -> errors.add(p.getError()));
            FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/last");
            request.addHeader(HttpHeaderNames.HOST, "localhost");
            if (ownClose) {
                request.addHeader(HttpHeaderNames.CONNECTION, "close");
            }
            channel.sendData(request).get(5, TimeUnit.SECONDS);
            assertArrayEquals(expected, received.get(5, TimeUnit.SECONDS));
            peer.get(5, TimeUnit.SECONDS);
            channel.close().get(5, TimeUnit.SECONDS);
            assertTrue(errors.isEmpty(), errors.toString());
        } finally {
            manager.shutdown();
            worker.shutdownNow();
            assertTrue(worker.awaitTermination(5, TimeUnit.SECONDS), "peer worker did not terminate");
        }
    }

    private ProtoConfig limits() {
        ProtoConfig config = new ProtoConfig();
        if (this.oneSlot) {
            config.setRcvSlotSize(1);
            config.setSndSlotSize(1);
        }
        return config;
    }

    private final class NetaServer implements AutoCloseable {
        private final    NetManager             manager     = new NetManager();
        private final    Queue<Throwable>       errors      = new ConcurrentLinkedQueue<>();
        private final    Queue<String>          seen        = new ConcurrentLinkedQueue<>();
        private final    Queue<FullHttpRequest> pending     = new ConcurrentLinkedQueue<>();
        private final    Set<NetChannel>        connections = ConcurrentHashMap.newKeySet();
        private final    int                    port;
        private volatile NetChannel             channel;

        private NetaServer(boolean respond) throws Exception {
            try {
                this.port = this.manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                    if (tls != null) {
                        SslConfig ssl = tls.netaConfig(true, "http/1.1");
                        ssl.setProtocols(new String[] { transport });
                        ctx.addLast("tls", limits(), new SslDuplex(ssl));
                    }

                    ctx.addLast("http", limits(), new HttpServerDuplex());
                    ctx.addLastDecoder("aggregate", limits(), new HttpRequestAggregator());
                    ctx.addLastDecoder("respond", new ProtoHandler<FullHttpRequest, Object>() {
                        @Override
                        public void onInit(String name, int size, ProtoContext context) {
                            channel = (NetChannel) context.getChannel();
                            connections.add(channel);
                            channel.subscribe(p -> !p.isSuccess(), SubscribeMode.SYNC, p -> errors.add(p.getError()));
                        }

                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpRequest> src, ProtoSndQueue<Object> dst) {
                            while (src.hasMore()) {
                                FullHttpRequest request = src.takeMessage();
                                assertFalse(request.isBad());
                                if (respond) {
                                    try {
                                        seen.add(request.uri());
                                        context.sendData(response(request.uri())).onFailed(f -> errors.add(f.getCause()));
                                    } finally {
                                        request.release();
                                    }
                                } else {
                                    pending.add(request);
                                    seen.add(request.uri());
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

        private FullHttpResponse response(String path) {
            HttpVersion version = path.startsWith("/http10") ? HttpVersion.HTTP_1_0 : HttpVersion.HTTP_1_1;
            FullHttpResponse response = new DefaultFullHttpResponse(version, HttpStatus.OK, ascii("abc"));
            if (!StringUtils.equals(path, "/delimited")) {
                response.addHeader(HttpHeaderNames.CONTENT_LENGTH, "3");
            }
            if (StringUtils.equals(path, "/http10-keep")) {
                response.addHeader(HttpHeaderNames.CONNECTION, "keep-alive");
            } else if (StringUtils.equals(path, "/server-close")) {
                response.addHeader(HttpHeaderNames.CONNECTION, "keep-alive");
                response.addHeader(HttpHeaderNames.CONNECTION, "close");
            }
            return response;
        }

        private void respondNext() throws Exception {
            FullHttpRequest request = this.pending.remove();
            try {
                this.channel.sendData(response(request.uri())).get(5, TimeUnit.SECONDS);
            } finally {
                request.release();
            }
        }

        @Override
        public void close() throws IOException {
            this.manager.shutdown();
            FullHttpRequest request;
            while ((request = this.pending.poll()) != null) {
                request.release();
            }
            assertTrue(this.errors.isEmpty(), this.errors.toString());
        }
    }

    private final class WireClient implements AutoCloseable {
        private final Socket     socket;
        private final Messages   messages = new Messages(true);
        private final HttpParser parser   = new HttpParser((HttpParser.ResponseHandler) this.messages);
        private       ByteBuffer pending  = ByteBuffer.allocate(0);
        private       boolean    inputEnded;

        private WireClient(int port) throws IOException {
            this.socket = tls == null ? new Socket() : tls.clientContext.getSocketFactory().createSocket();
            try {
                this.socket.connect(new InetSocketAddress("localhost", port), 5000);
                this.socket.setSoTimeout(5000);
                if (this.socket instanceof SSLSocket ssl) {
                    ssl.setEnabledProtocols(new String[] { transport });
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

        private void send(String bytes) throws IOException {
            this.socket.getOutputStream().write(bytes.getBytes(StandardCharsets.US_ASCII));
            this.socket.getOutputStream().flush();
        }

        private void readResponses(int count) throws IOException {
            byte[] bytes = new byte[4096];
            while (this.messages.bodies.size() < count) {
                if (this.parser.isComplete()) {
                    this.parser.reset();
                }
                if (!this.pending.hasRemaining()) {
                    int read = this.socket.getInputStream().read(bytes);
                    if (read < 0) {
                        this.inputEnded = true;
                        this.parser.atEOF();
                        this.parser.parseNext(ByteBuffer.allocate(0));
                        assertEquals(count, this.messages.bodies.size(), "response ended early");
                        break;
                    }

                    this.pending = ByteBuffer.wrap(bytes, 0, read);
                }
                this.parser.parseNext(this.pending);
            }
        }

        private void awaitClose() throws IOException {
            assertFalse(this.pending.hasRemaining(), "bytes followed the final response");
            if (!this.inputEnded) {
                assertEquals(-1, this.socket.getInputStream().read());
                this.inputEnded = true;
            }
        }

        @Override
        public void close() throws IOException {
            this.socket.close();
        }
    }

    private static final class Messages implements HttpParser.RequestHandler, HttpParser.ResponseHandler {
        private final boolean               response;
        private final List<String>          bodies  = new ArrayList<>();
        private final List<String>          targets = new ArrayList<>();
        private final List<HttpFields>      headers = new ArrayList<>();
        private final ByteArrayOutputStream body    = new ByteArrayOutputStream();
        private       HttpFields            current;

        private Messages(boolean response) {
            this.response = response;
        }

        @Override
        public boolean startRequest(String method, String uri, org.eclipse.jetty.http.HttpVersion version) {
            assertFalse(this.response);
            assertEquals("GET", method);
            this.targets.add(uri);
            this.current = new HttpFields();
            this.body.reset();
            return false;
        }

        @Override
        public boolean startResponse(org.eclipse.jetty.http.HttpVersion version, int status, String reason) {
            assertTrue(this.response);
            assertEquals(200, status);
            this.current = new HttpFields();
            this.body.reset();
            return false;
        }

        @Override
        public void parsedHeader(HttpField field) {
            this.current.add(field);
        }

        @Override
        public boolean content(ByteBuffer content) {
            byte[] bytes = new byte[content.remaining()];
            content.get(bytes);
            this.body.writeBytes(bytes);
            return false;
        }

        @Override
        public boolean messageComplete() {
            this.bodies.add(this.body.toString(StandardCharsets.US_ASCII));
            this.headers.add(this.current);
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
