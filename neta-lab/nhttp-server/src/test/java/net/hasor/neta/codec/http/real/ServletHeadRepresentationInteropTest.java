/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.HttpServlet;
import net.hasor.nhttp.server.NetaHttpServer;
import net.hasor.nhttp.server.ServletRequest;
import net.hasor.nhttp.server.ServletResponse;
import okhttp3.Headers;
import okhttp3.internal.concurrent.TaskRunner;
import okhttp3.internal.http2.Header;
import okhttp3.internal.http2.Http2Connection;
import okhttp3.internal.http2.Http2Stream;
import okio.Okio;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

public class ServletHeadRepresentationInteropTest {
    private static final String            BODY       = "resource-内容";
    private static final byte[]            BODY_BYTES = BODY.getBytes(StandardCharsets.UTF_8);
    private static final String            LENGTH     = Integer.toString(BODY_BYTES.length);
    private static       ServletInteropTls tls;

    @BeforeAll
    public static void setupTls() throws Exception {
        tls = ServletInteropTls.create();
    }

    public static Stream<Arguments> protocols() {
        return Stream.of("HTTP/1.0", "HTTP/1.1", "HTTP/2").flatMap(version -> Stream.of("TCP", "TLSv1.2", "TLSv1.3").map(transport -> Arguments.of(version, transport)));
    }

    @ParameterizedTest
    @MethodSource("protocols")
    @Timeout(15)
    public void metadataOnlyHeadOmitsUnknownLength(String version, String transport) throws Exception {
        try (Peer peer = new Peer(version, transport)) {
            assertRepresentation(peer.exchange("GET", "/metadata"), LENGTH, BODY_BYTES);
            WireResponse head = peer.exchange("HEAD", "/metadata");
            assertEquals("head-only", head.headers.get("X-Representation"));
            assertNoContent(head);
            assertNull(head.headers.get(HttpHeaderNames.CONTENT_LENGTH));
        }
    }

    @ParameterizedTest
    @MethodSource("protocols")
    @Timeout(15)
    public void headThatGeneratesRepresentationUsesByteLengthAndSendsNoBody(String version, String transport) throws Exception {
        try (Peer peer = new Peer(version, transport)) {
            for (String path : List.of("/default", "/counted")) {
                assertRepresentation(peer.exchange("GET", path), LENGTH, BODY_BYTES);
                assertRepresentation(peer.exchange("HEAD", path), LENGTH, new byte[0]);
            }
            assertRepresentation(peer.exchange("GET", "/streaming"), LENGTH, BODY_BYTES);
            assertNoContent(peer.exchange("HEAD", "/streaming"));
        }
    }

    @ParameterizedTest
    @MethodSource("protocols")
    @Timeout(15)
    public void explicitHeadLengthsSurviveIncludingZero(String version, String transport) throws Exception {
        try (Peer peer = new Peer(version, transport)) {
            assertRepresentation(peer.exchange("GET", "/explicit"), LENGTH, BODY_BYTES);
            assertRepresentation(peer.exchange("HEAD", "/explicit"), LENGTH, new byte[0]);
            assertRepresentation(peer.exchange("GET", "/empty"), "0", new byte[0]);
            assertRepresentation(peer.exchange("HEAD", "/empty"), "0", new byte[0]);
        }
    }

    @ParameterizedTest
    @MethodSource("protocols")
    @Timeout(15)
    public void completedGetRenderingSuppliesAZeroHeadLength(String version, String transport) throws Exception {
        try (Peer peer = new Peer(version, transport)) {
            for (String path : List.of("/default-empty", "/delegated-empty")) {
                assertRepresentation(peer.exchange("GET", path), "0", new byte[0]);
                assertRepresentation(peer.exchange("HEAD", path), "0", new byte[0]);
            }

            WireResponse flushed = peer.exchange("HEAD", "/flush-empty");
            assertNoContent(flushed);
            assertNull(flushed.headers.get(HttpHeaderNames.CONTENT_LENGTH));
        }
    }

    @ParameterizedTest
    @MethodSource("protocols")
    @Timeout(15)
    public void nonRenderingFiltersAndAsyncRedispatchDoNotInheritAZeroLength(String version, String transport) throws Exception {
        try (Peer peer = new Peer(version, transport)) {
            for (String path : List.of("/filtered-head", "/redispatched-head", "/filter-redispatched-head")) {
                assertRepresentation(peer.exchange("GET", path), LENGTH, BODY_BYTES);
                WireResponse head = peer.exchange("HEAD", path);
                assertNoContent(head);
                assertNull(head.headers.get(HttpHeaderNames.CONTENT_LENGTH));
            }

            WireResponse error = peer.exchange("HEAD", "/failed-after-rendering");
            assertEquals(500, error.status);
            assertArrayEquals(new byte[0], error.body);
            assertNull(error.headers.get(HttpHeaderNames.CONTENT_LENGTH));
        }
    }

    private static void assertRepresentation(WireResponse response, String length, byte[] body) {
        assertEquals(200, response.status);
        assertEquals(length, response.headers.get(HttpHeaderNames.CONTENT_LENGTH));
        assertArrayEquals(body, response.body);
    }

    private static void assertNoContent(WireResponse response) {
        assertEquals(200, response.status);
        assertArrayEquals(new byte[0], response.body);
    }

    private static final class WireResponse {
        private final int status;
        private final Headers headers;
        private final byte[] body;

        private WireResponse(int status, Headers headers, byte[] body) {
            this.status = status;
            this.headers = headers;
            this.body = body;
        }

        public int getStatus() {
            return this.status;
        }

        public Headers getHeaders() {
            return this.headers;
        }

        public byte[] getBody() {
            return this.body;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof WireResponse other
                && this.status == other.status
                && java.util.Objects.equals(this.headers, other.headers)
                && java.util.Objects.equals(this.body, other.body);
        }

        @Override
        public int hashCode() {
            int hash = Integer.hashCode(this.status);
            hash = 31 * hash + java.util.Objects.hashCode(this.headers);
            hash = 31 * hash + java.util.Objects.hashCode(this.body);
            return hash;
        }

        @Override
        public String toString() {
            return "WireResponse[status=" + this.status + ", headers=" + this.headers + ", body=" + this.body + "]";
        }
    }

    private static final class Peer implements AutoCloseable {
        private final NetaHttpServer  server = new NetaHttpServer().http2(true);
        private final String          version;
        private final String          transport;
        private final boolean         secure;
        private final Http2Connection connection;
        private final int             port;

        private Peer(String version, String transport) throws Exception {
            this.version = version;
            this.transport = transport;
            this.secure = !StringUtils.equals("TCP", transport);

            this.server.addServlet("/default", new HttpServlet() {
                @Override
                protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                    response.write(BODY);
                }
            });
            for (String path : List.of("/metadata", "/counted", "/streaming", "/explicit", "/empty")) {
                this.server.addServlet(path, new HttpServlet() {
                    @Override
                    protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                        if (!StringUtils.equals("/empty", path)) {
                            response.write(BODY);
                        }
                    }

                    @Override
                    protected void doHead(ServletRequest request, ServletResponse response) throws IOException {
                        switch (path) {
                            case "/metadata" -> response.setHeader("X-Representation", "head-only");
                            case "/counted" -> response.getOutputStream().write(BODY_BYTES);
                            case "/streaming" -> {
                                response.getOutputStream().write(BODY_BYTES);
                                response.flushBuffer();
                            }
                            case "/explicit" -> response.setContentLength(BODY_BYTES.length);
                            case "/empty" -> response.setContentLength(0);
                            default -> throw new IllegalStateException(path);
                        }
                    }
                });
            }
            this.server.addServlet("/default-empty", new HttpServlet() {
                @Override
                protected void doGet(ServletRequest request, ServletResponse response) {
                }
            });
            this.server.addFilter("/default-empty", (request, response, chain) -> chain.doFilter(request, response));
            this.server.addServlet("/delegated-empty", new HttpServlet() {
                @Override
                protected void doGet(ServletRequest request, ServletResponse response) {
                }

                @Override
                protected void doHead(ServletRequest request, ServletResponse response) throws IOException {
                    super.doHead(request, response);
                }
            });
            this.server.addServlet("/flush-empty", new HttpServlet() {
                @Override
                protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                    response.flushBuffer();
                }
            });
            this.server.addServlet("/filtered-head", new HttpServlet() {
                @Override
                protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                    response.write(BODY);
                }
            });
            this.server.addFilter("/filtered-head", (request, response, chain) -> {
                if (!StringUtils.equals("HEAD", request.getMethod())) {
                    chain.doFilter(request, response);
                }
            });
            this.server.addServlet("/redispatched-head", new HttpServlet() {
                @Override
                protected void doGet(ServletRequest request, ServletResponse response) {
                    request.startAsync().dispatch("/metadata");
                }
            });
            this.server.addServlet("/filter-redispatched-head", new HttpServlet() {
                @Override
                protected void doGet(ServletRequest request, ServletResponse response) {
                }
            });
            this.server.addFilter("/filter-redispatched-head", (request, response, chain) -> {
                chain.doFilter(request, response);
                request.startAsync().dispatch("/metadata");
            });
            this.server.addServlet("/failed-after-rendering", new HttpServlet() {
                @Override
                protected void doGet(ServletRequest request, ServletResponse response) {
                }
            });
            this.server.addFilter("/failed-after-rendering", (request, response, chain) -> {
                chain.doFilter(request, response);
                throw new IOException("replace the uncommitted rendered response");
            });
            this.server.errorHandler((status, message, failure, request, response) -> {
                response.setStatus(status);
                if (!StringUtils.equals("HEAD", request.getMethod())) {
                    response.write(BODY);
                }
            });

            InetSocketAddress bind = new InetSocketAddress("127.0.0.1", 0);
            try {
                if (this.secure) {
                    SslConfig config = new SslConfig();
                    config.setSslContext(tls.server);
                    config.setProtocols(new String[] { transport });
                    this.server.ssl(config).startSSL(bind);
                } else {
                    this.server.start(bind);
                }
                this.port = this.server.getLocalAddress().getPort();
                this.connection = StringUtils.equals("HTTP/2", version) ? this.openHttp2() : null;
            } catch (Exception | Error failure) {
                this.server.stop();
                throw failure;
            }
        }

        private Socket socket(String alpn) throws IOException {
            Socket socket = this.secure ? tls.client.getSocketFactory().createSocket() : new Socket();
            try {
                socket.connect(new InetSocketAddress("localhost", this.port), 5000);
                socket.setSoTimeout(5000);
                if (socket instanceof SSLSocket encrypted) {
                    SSLParameters parameters = encrypted.getSSLParameters();
                    parameters.setApplicationProtocols(new String[] { alpn });
                    parameters.setProtocols(new String[] { this.transport });
                    parameters.setEndpointIdentificationAlgorithm("HTTPS");
                    encrypted.setSSLParameters(parameters);
                    encrypted.startHandshake();
                    assertEquals(alpn, encrypted.getApplicationProtocol());
                }
                return socket;
            } catch (IOException | RuntimeException | Error failure) {
                closeAfterFailure(socket, failure);
                throw failure;
            }
        }

        private Http2Connection openHttp2() throws IOException {
            Socket socket = this.socket("h2");
            socket.setSoTimeout(0);
            try {
                Http2Connection h2 = new Http2Connection.Builder(true, TaskRunner.INSTANCE).socket(socket, "localhost").build();
                h2.start();
                return h2;
            } catch (IOException | RuntimeException | Error failure) {
                closeAfterFailure(socket, failure);
                throw failure;
            }
        }

        private WireResponse exchange(String method, String path) throws IOException {
            if (this.connection != null) {
                Http2Stream stream = this.connection.newStream(List.of(new Header(":method", method), new Header(":scheme", this.secure ? "https" : "http"), new Header(":authority", "localhost:" + this.port), new Header(":path", path)), false);
                stream.readTimeout().timeout(5, TimeUnit.SECONDS);
                this.connection.flush();
                Headers fields = stream.takeHeaders();
                return new WireResponse(Integer.parseInt(fields.get(":status")), fields, Okio.buffer(stream.getSource()).readByteArray());
            }

            try (Socket socket = this.socket("http/1.1")) {
                String request = method + " " + path + " " + this.version + "\r\nHost: localhost\r\nConnection: close\r\n\r\n";
                socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
                socket.getOutputStream().flush();
                String wire = new String(socket.getInputStream().readAllBytes(), StandardCharsets.ISO_8859_1);
                int content = wire.indexOf("\r\n\r\n");
                assertTrue(content > 0, wire);
                String[] lines = wire.substring(0, content).split("\r\n");
                Headers.Builder fields = new Headers.Builder();
                for (int i = 1; i < lines.length; i++) {
                    fields.add(lines[i]);
                }
                return new WireResponse(Integer.parseInt(lines[0].split(" ")[1]), fields.build(), wire.substring(content + 4).getBytes(StandardCharsets.ISO_8859_1));
            }
        }

        private static void closeAfterFailure(Socket socket, Throwable failure) {
            try {
                socket.close();
            } catch (IOException closeFailure) {
                failure.addSuppressed(closeFailure);
            }
        }

        @Override
        public void close() throws IOException {
            try {
                this.server.stop();
            } finally {
                if (this.connection != null) {
                    this.connection.close();
                }
            }
        }
    }
}
