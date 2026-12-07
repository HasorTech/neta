/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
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
import okhttp3.internal.http2.*;
import okio.BufferedSource;
import okio.Okio;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

public final class ServletLastModifiedInteropTest {
    private static final String            EXPLICIT       = "Sun, 06 Nov 1994 08:49:37 GMT";
    private static final String            OLDER          = "Sat, 05 Nov 1994 08:49:37 GMT";
    private static final String            FUTURE         = "Fri, 01 Jan 2100 00:00:00 GMT";
    private static final String            FUTURE_ASCTIME = "Fri Jan  1 00:00:00 2100";
    private static final String            FUTURE_RFC850  = "Saturday, 01-Jan-50 00:00:00 GMT";
    private static final String            OLDER_ASCTIME  = "Sat Nov  5 08:49:37 1994";
    private static final String            LEAP_SECOND    = "Sat, 31 Dec 2016 23:59:60 GMT";
    private static final String            MALFORMED      = "invalid-date";
    private static final String            RANGE          = "bytes=0-1";
    private static final String            TAG            = "\"selected\"";
    private static       ServletInteropTls tls;

    @BeforeAll
    public static void setupTls() throws Exception {
        tls = ServletInteropTls.create();
    }

    @ParameterizedTest
    @ValueSource(strings = { "TCP", "TLSv1.2", "TLSv1.3" })
    @Timeout(20)
    public void http1UsesTheActualOriginationDate(String transport) throws Exception {
        try (Peer peer = new Peer(transport)) {
            for (String protocol : List.of("HTTP/1.0", "HTTP/1.1")) {
                assertFields(peer.exchange(protocol, "/generated", null, null), 200, null, null);
                assertFields(peer.exchange(protocol, "/explicit", null, null), 200, EXPLICIT, EXPLICIT);
                assertFields(peer.exchange(protocol, "/older", null, null), 200, EXPLICIT, OLDER);
                assertFields(peer.exchange(protocol, "/equal", null, null), 200, EXPLICIT, EXPLICIT);
                assertFields(peer.exchange(protocol, "/missing", null, null), 200, EXPLICIT, null);
                assertFields(peer.exchange(protocol, "/malformed", null, null), 200, EXPLICIT, null);
                assertFields(peer.exchange(protocol, "/bad-date", null, null), 200, null, null);
                assertFields(peer.exchange(protocol, "/stream", null, null), 200, null, null);
                assertEquals(FUTURE, peer.appHeaderAfterFlush.get());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "TCP", "TLSv1.2", "TLSv1.3" })
    @Timeout(20)
    public void http2UsesTheActualOriginationDate(String transport) throws Exception {
        try (Peer peer = new Peer(transport); Http2Connection connection = peer.http2()) {
            assertFields(peer.request(connection, "/generated", null, null), 200, null, null);
            assertFields(peer.request(connection, "/explicit", null, null), 200, EXPLICIT, EXPLICIT);
            assertFields(peer.request(connection, "/older", null, null), 200, EXPLICIT, OLDER);
            assertFields(peer.request(connection, "/equal", null, null), 200, EXPLICIT, EXPLICIT);
            assertFields(peer.request(connection, "/missing", null, null), 200, EXPLICIT, null);
            assertFields(peer.request(connection, "/malformed", null, null), 200, EXPLICIT, null);
            assertFields(peer.request(connection, "/bad-date", null, null), 200, null, null);
            assertFields(peer.request(connection, "/stream", null, null), 200, null, null);
            assertEquals(FUTURE, peer.appHeaderAfterFlush.get());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "TCP", "TLSv1.2", "TLSv1.3" })
    @Timeout(20)
    public void malformedLastModifiedIsOmittedAfterIfRangeValidation(String transport) throws Exception {
        try (Peer peer = new Peer(transport); Http2Connection connection = peer.http2()) {
            for (String protocol : List.of("HTTP/1.0", "HTTP/1.1")) {
                assertTrue(StringUtils.isEmpty(peer.exchange(protocol, "/range-malformed", RANGE, EXPLICIT)));
                assertFields(peer.exchange(protocol, "/range-missing", RANGE, EXPLICIT), 206, EXPLICIT, null);
                assertFields(peer.exchange(protocol, "/range-malformed", RANGE, TAG), 206, EXPLICIT, null);
            }

            Http2Stream rejected = peer.request(connection, "/range-malformed", RANGE, EXPLICIT);
            assertEquals(ErrorCode.CANCEL, assertThrows(StreamResetException.class, rejected::takeHeaders).errorCode);
            assertFields(peer.request(connection, "/range-missing", RANGE, EXPLICIT), 206, EXPLICIT, null);
            assertFields(peer.request(connection, "/range-malformed", RANGE, TAG), 206, EXPLICIT, null);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "TCP", "TLSv1.2", "TLSv1.3" })
    @Timeout(20)
    public void duplicateLastModifiedStillRejectsTheResponse(String transport) throws Exception {
        try (Peer peer = new Peer(transport); Http2Connection connection = peer.http2()) {
            for (String protocol : List.of("HTTP/1.0", "HTTP/1.1")) {
                String wire = peer.exchange(protocol, "/range-duplicate", RANGE, TAG);
                assertFalse(wire.contains("\r\n\r\n"), wire);
            }

            Http2Stream rejected = peer.request(connection, "/range-duplicate", RANGE, TAG);
            assertThrows(StreamResetException.class, rejected::takeHeaders);
            assertFields(peer.request(connection, "/range-missing", RANGE, EXPLICIT), 206, EXPLICIT, null);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "TCP", "TLSv1.2", "TLSv1.3" })
    @Timeout(20)
    public void ifRangeComparesTheLastModifiedThatWillBeSent(String transport) throws Exception {
        try (Peer peer = new Peer(transport); Http2Connection connection = peer.http2()) {
            for (String protocol : List.of("HTTP/1.0", "HTTP/1.1")) {
                assertFields(peer.exchange(protocol, "/range", RANGE, EXPLICIT), 206, EXPLICIT, EXPLICIT);
                assertTrue(StringUtils.isEmpty(peer.exchange(protocol, "/range", RANGE, FUTURE)));
            }

            assertFields(peer.request(connection, "/range", RANGE, EXPLICIT), 206, EXPLICIT, EXPLICIT);
            Http2Stream rejected = peer.request(connection, "/range", RANGE, FUTURE);
            assertEquals(ErrorCode.CANCEL, assertThrows(StreamResetException.class, rejected::takeHeaders).errorCode);
            assertFields(peer.request(connection, "/older", null, null), 200, EXPLICIT, OLDER);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "TCP", "TLSv1.2", "TLSv1.3" })
    @Timeout(20)
    public void legacyLastModifiedCanBeComparedWithTheActualResponseDate(String transport) throws Exception {
        try (Peer peer = new Peer(transport); Http2Connection connection = peer.http2()) {
            for (String protocol : List.of("HTTP/1.0", "HTTP/1.1")) {
                assertFields(peer.exchange(protocol, "/future-asctime", null, null), 200, null, null);
                assertFields(peer.exchange(protocol, "/future-rfc850", null, null), 200, EXPLICIT, EXPLICIT);
                assertFields(peer.exchange(protocol, "/older-asctime", null, null), 200, EXPLICIT, OLDER);
                assertFields(peer.exchange(protocol, "/leap-second", null, null), 200, LEAP_SECOND, LEAP_SECOND);
            }

            assertFields(peer.request(connection, "/future-asctime", null, null), 200, null, null);
            assertFields(peer.request(connection, "/future-rfc850", null, null), 200, EXPLICIT, EXPLICIT);
            assertFields(peer.request(connection, "/older-asctime", null, null), 200, EXPLICIT, OLDER);
            assertFields(peer.request(connection, "/leap-second", null, null), 200, LEAP_SECOND, LEAP_SECOND);
        }
    }

    private static void assertFields(String wire, int status, String date, String modified) {
        assertTrue(wire.startsWith("HTTP/1.0 " + status + " ") || wire.startsWith("HTTP/1.1 " + status + " "), wire);
        int end = wire.indexOf("\r\n\r\n");
        assertTrue(end > 0, wire);
        String[] lines = wire.substring(0, end).split("\r\n");
        Headers.Builder fields = new Headers.Builder();
        for (int index = 1; index < lines.length; index++) {
            fields.add(lines[index]);
        }
        assertFields(fields.build(), date, modified);
        if (status == 206) {
            assertEquals("ok", wire.substring(end + 4));
        }
    }

    private static void assertFields(Http2Stream stream, int status, String date, String modified) throws IOException {
        Headers fields = stream.takeHeaders();
        assertEquals(Integer.toString(status), fields.get(":status"));
        try (BufferedSource body = Okio.buffer(stream.getSource())) {
            assertEquals("ok", body.readUtf8());
        }
        assertFields(fields, date, modified);
    }

    private static void assertFields(Headers fields, String date, String modified) {
        List<String> dates = fields.values(HttpHeaderNames.DATE);
        assertEquals(1, dates.size());
        if (date == null) {
            assertEquals(dates, fields.values(HttpHeaderNames.LAST_MODIFIED), "future value must match the automatically generated Date");
        } else {
            assertEquals(date, dates.get(0));
            assertEquals(modified == null ? List.of() : List.of(modified), fields.values(HttpHeaderNames.LAST_MODIFIED));
        }
    }

    private static final class Peer implements AutoCloseable {
        private final NetaHttpServer          server              = new NetaHttpServer().http2(true);
        private final AtomicReference<String> appHeaderAfterFlush = new AtomicReference<>();
        private final String                  transport;
        private final boolean                 secure;
        private final InetSocketAddress       address;

        private Peer(String transport) throws Exception {
            this.transport = transport;
            this.secure = !StringUtils.equals("TCP", transport);
            this.server.addServlet("/*", new HttpServlet() {
                @Override
                protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                    String path = request.getRequestPath();
                    switch (path) {
                        case "/generated", "/stream" -> response.setHeader(HttpHeaderNames.LAST_MODIFIED, FUTURE);
                        case "/explicit" -> {
                            response.setHeader(HttpHeaderNames.DATE, EXPLICIT);
                            response.setHeader(HttpHeaderNames.LAST_MODIFIED, FUTURE);
                        }
                        case "/range" -> {
                            response.setHeader(HttpHeaderNames.DATE, "Sun Nov  6 08:49:37 1994");
                            response.setHeader(HttpHeaderNames.LAST_MODIFIED, FUTURE);
                        }
                        case "/range-malformed", "/range-duplicate" -> {
                            response.setHeader(HttpHeaderNames.DATE, EXPLICIT);
                            response.setHeader(HttpHeaderNames.LAST_MODIFIED, MALFORMED);
                            if (StringUtils.equals("/range-duplicate", path)) {
                                response.addHeader(HttpHeaderNames.LAST_MODIFIED, EXPLICIT);
                            }
                            response.setHeader(HttpHeaderNames.ETAG, TAG);
                        }
                        case "/older" -> {
                            response.setHeader(HttpHeaderNames.DATE, EXPLICIT);
                            response.setHeader(HttpHeaderNames.LAST_MODIFIED, OLDER);
                        }
                        case "/equal" -> {
                            response.setHeader(HttpHeaderNames.DATE, EXPLICIT);
                            response.setHeader(HttpHeaderNames.LAST_MODIFIED, "Sunday, 06-Nov-94 08:49:37 GMT");
                        }
                        case "/future-asctime" -> response.setHeader(HttpHeaderNames.LAST_MODIFIED, FUTURE_ASCTIME);
                        case "/future-rfc850" -> {
                            response.setHeader(HttpHeaderNames.DATE, EXPLICIT);
                            response.setHeader(HttpHeaderNames.LAST_MODIFIED, FUTURE_RFC850);
                        }
                        case "/older-asctime" -> {
                            response.setHeader(HttpHeaderNames.DATE, EXPLICIT);
                            response.setHeader(HttpHeaderNames.LAST_MODIFIED, OLDER_ASCTIME);
                        }
                        case "/leap-second" -> {
                            response.setHeader(HttpHeaderNames.DATE, LEAP_SECOND);
                            response.setHeader(HttpHeaderNames.LAST_MODIFIED, "Sat Dec 31 23:59:60 2016");
                        }
                        case "/missing", "/range-missing" -> response.setHeader(HttpHeaderNames.DATE, EXPLICIT);
                        case "/malformed" -> {
                            response.setHeader(HttpHeaderNames.DATE, EXPLICIT);
                            response.setHeader(HttpHeaderNames.LAST_MODIFIED, MALFORMED);
                        }
                        case "/bad-date" -> {
                            response.setHeader(HttpHeaderNames.DATE, MALFORMED);
                            response.setHeader(HttpHeaderNames.LAST_MODIFIED, FUTURE);
                        }
                        default -> fail("unexpected servlet route " + path);
                    }
                    if (path.startsWith("/range")) {
                        response.setStatus(206);
                        response.setHeader(HttpHeaderNames.CONTENT_RANGE, "bytes 0-1/3");
                    }
                    if (StringUtils.equals("/stream", path)) {
                        response.flushBuffer();
                        Peer.this.appHeaderAfterFlush.set(response.getHeader(HttpHeaderNames.LAST_MODIFIED));
                    }
                    response.write("ok");
                }
            });

            InetSocketAddress bind = new InetSocketAddress("127.0.0.1", 0);
            if (this.secure) {
                SslConfig config = new SslConfig();
                config.setSslContext(tls.server);
                config.setProtocols(new String[] { transport });
                this.server.ssl(config).startSSL(bind);
            } else {
                this.server.start(bind);
            }
            this.address = this.server.getLocalAddress();
        }

        private String exchange(String version, String path, String range, String ifRange) throws IOException {
            try (Socket socket = this.connect("http/1.1")) {
                StringBuilder request = new StringBuilder("GET ").append(path).append(' ').append(version).append("\r\nHost: localhost\r\nConnection: close\r\n");
                if (range != null) {
                    request.append("Range: ").append(range).append("\r\n");
                }
                if (ifRange != null) {
                    request.append("If-Range: ").append(ifRange).append("\r\n");
                }
                socket.getOutputStream().write(request.append("\r\n").toString().getBytes(StandardCharsets.US_ASCII));
                socket.getOutputStream().flush();
                return new String(socket.getInputStream().readAllBytes(), StandardCharsets.US_ASCII);
            }
        }

        private Socket connect(String protocol) throws IOException {
            Socket socket = this.secure ? tls.client.getSocketFactory().createSocket() : new Socket();
            try {
                socket.connect(new InetSocketAddress("localhost", this.address.getPort()), 5000);
                socket.setSoTimeout(5000);
                if (socket instanceof SSLSocket encrypted) {
                    SSLParameters parameters = encrypted.getSSLParameters();
                    parameters.setProtocols(new String[] { this.transport });
                    parameters.setApplicationProtocols(new String[] { protocol });
                    parameters.setEndpointIdentificationAlgorithm("HTTPS");
                    encrypted.setSSLParameters(parameters);
                    encrypted.startHandshake();
                    assertEquals(protocol, encrypted.getApplicationProtocol());
                    assertEquals(this.transport, encrypted.getSession().getProtocol());
                }
                return socket;
            } catch (IOException | RuntimeException | Error failure) {
                closeFailedSocket(socket, failure);
                throw failure;
            }
        }

        private Http2Connection http2() throws IOException {
            Socket socket = this.connect("h2");
            try {
                socket.setSoTimeout(0);
                Http2Connection connection = new Http2Connection.Builder(true, TaskRunner.INSTANCE).socket(socket, "localhost").build();
                connection.start();
                return connection;
            } catch (IOException | RuntimeException | Error failure) {
                closeFailedSocket(socket, failure);
                throw failure;
            }
        }

        private Http2Stream request(Http2Connection connection, String path, String range, String ifRange) throws IOException {
            List<Header> headers = new ArrayList<>(List.of(new Header(":method", "GET"), new Header(":scheme", this.secure ? "https" : "http"), new Header(":authority", "localhost:" + this.address.getPort()), new Header(":path", path)));
            if (range != null) {
                headers.add(new Header(HttpHeaderNames.RANGE, range));
            }
            if (ifRange != null) {
                headers.add(new Header(HttpHeaderNames.IF_RANGE, ifRange));
            }
            Http2Stream stream = connection.newStream(headers, false);
            stream.readTimeout().timeout(5, TimeUnit.SECONDS);
            connection.flush();
            return stream;
        }

        private static void closeFailedSocket(Socket socket, Throwable cause) {
            try {
                socket.close();
            } catch (IOException failure) {
                cause.addSuppressed(failure);
            }
        }

        @Override
        public void close() {
            this.server.stop();
        }
    }
}
