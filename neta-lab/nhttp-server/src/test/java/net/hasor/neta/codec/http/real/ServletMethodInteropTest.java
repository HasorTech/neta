/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.codec.http.headers.HttpDate;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.*;
import okhttp3.ConnectionSpec;
import okhttp3.OkHttpClient;
import okhttp3.Protocol;
import okhttp3.RequestBody;
import okhttp3.internal.concurrent.TaskRunner;
import okhttp3.internal.http2.*;
import okio.BufferedSource;
import okio.Okio;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.api.Connection;
import org.eclipse.jetty.client.api.ContentResponse;
import org.eclipse.jetty.client.api.Request;
import org.eclipse.jetty.client.util.FutureResponseListener;
import org.eclipse.jetty.http.*;
import org.eclipse.jetty.util.Promise;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "transport={0},version={1}", quoteTextArguments = false)
@MethodSource("parameters")
public class ServletMethodInteropTest {
    private static ServletInteropTls tls;
    private final  String            transport;
    private final  String            version;

    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            for (String version : new String[] { "HTTP/1.0", "HTTP/1.1", "HTTP/2.0" }) {
                result.add(new Object[] { transport, version });
            }
        }

        return result;
    }

    public ServletMethodInteropTest(String transport, String version) {
        this.transport = transport;
        this.version = version;
    }

    @BeforeAll
    public static void trust() throws Exception {
        tls = ServletInteropTls.create();
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void methodCaseNeverDispatchesToADifferentMethod() throws Exception {
        try (Peer peer = new Peer(true)) {
            for (String method : new String[] { "get", "Get", "post", "head", "options", "patch", "UNKNOWN", "TRACE" }) {
                int reads = peer.reads.get();
                int writes = peer.writes.get();
                peer.exchange("/read", method, 501, null, null);

                assertEquals(reads, peer.reads.get());
                assertEquals(writes, peer.writes.get());

                peer.exchange("/read", "GET", 200, null, "read");
                assertEquals(reads + 1, peer.reads.get());
            }
            peer.sameConnection();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rejectedKnownMethodsCarryResourceAllowAndKeepTheConnectionUsable() throws Exception {
        try (Peer peer = new Peer()) {
            for (String method : new String[] { "POST", "PUT", "DELETE", "PATCH" }) {
                peer.exchange("/read", method, 405, "GET, HEAD, OPTIONS", null);
                assertEquals(0, peer.writes.get());
                peer.exchange("/read", "GET", 200, null, "read");
            }
            peer.exchange("/write", "GET", 405, "POST, OPTIONS", null);
            peer.exchange("/write", "POST", 200, null, "write");

            assertEquals(4, peer.reads.get());
            assertEquals(1, peer.writes.get());
            peer.sameConnection();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "buffered", "error", "streaming" })
    public void explicitlySelected405RequiresAllow(String mode) throws Exception {
        try (Peer peer = new Peer()) {
            peer.assertRejected("/deny/" + mode + "/missing", "GET", 405);
            assertEquals(1, peer.rejections.get());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "buffered", "error", "streaming" })
    public void explicitlySelected405PreservesResourceAllow(String mode) throws Exception {
        try (Peer peer = new Peer()) {
            peer.exchange("/deny/" + mode + "/empty", "GET", 405, "", null);
        }
        try (Peer peer = new Peer()) {
            peer.exchange("/deny/" + mode + "/dynamic", "GET", 405, "POST, X-FIXTURE", null);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "buffered", "error", "streaming" })
    public void explicitlySelected405RejectsAnInvalidMethodList(String mode) throws Exception {
        try (Peer peer = new Peer()) {
            peer.assertRejected("/deny/" + mode + "/invalid", "GET", 405);
            assertEquals(1, peer.rejections.get());
        }
    }

    @ParameterizedTest
    @ValueSource(ints = { 304, 416 })
    public void postCannotReturnNotModifiedOrRangeNotSatisfiable(int status) throws Exception {
        try (Peer peer = new Peer()) {
            peer.assertRejected("/post-status/" + status, "POST", status);
            assertEquals(1, peer.writes.get());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "PUT", "DELETE" })
    public void otherWriteMethodsCannotReturnNotModified(String method) throws Exception {
        try (Peer peer = new Peer()) {
            peer.assertRejected("/post-status/304", method, 304);
            assertEquals(1, peer.writes.get());
        }
    }

    @Test
    public void resourceReturnsConditionalAndRangeStatusesForTheApplicableMethods() throws Exception {
        try (Peer peer = new Peer()) {
            peer.exchange("/post-status/304", "GET", 304, null, "", Map.of("If-None-Match", "\"current\""));
            peer.exchange("/post-status/304", "HEAD", 304, null, "", Map.of("If-None-Match", "\"current\""));
            peer.exchange("/post-status/412", "PUT", 412, null, "", Map.of("If-None-Match", "\"current\""));
            peer.exchange("/post-status/416", "GET", 416, null, "", Map.of("Range", "bytes=10-20"));
            peer.exchange("/write", "POST", 200, null, "write");
            peer.sameConnection();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void optionsAdvertisesOnlyThatResourcesHandlersWithoutCallingThem() throws Exception {
        try (Peer peer = new Peer()) {
            for (int i = 0; i < 2; i++) {
                peer.exchange("/read", "OPTIONS", 200, "GET, HEAD, OPTIONS", "");
                peer.exchange("/write", "OPTIONS", 200, "POST, OPTIONS", "");
                peer.exchange("/empty", "OPTIONS", 200, "OPTIONS", "");
            }
            assertEquals(0, peer.reads.get());
            assertEquals(0, peer.writes.get());
            peer.exchange("/read", "GET", 200, null, "read");
            peer.exchange("/write", "POST", 200, null, "write");
            peer.sameConnection();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void headKeepsRepresentationLengthSetAsAHeader() throws Exception {
        verifyRepresentationLength("header");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void headKeepsRepresentationLengthSetByTheLengthSetter() throws Exception {
        verifyRepresentationLength("setter");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void aLaterHeaderReplacesTheLengthSetter() throws Exception {
        verifyRepresentationLength("setter-then-header");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void aLaterLengthSetterReplacesTheHeader() throws Exception {
        verifyRepresentationLength("header-then-setter");
    }

    private void verifyRepresentationLength(String mode) throws Exception {
        try (Peer peer = new Peer()) {
            String path = "/metadata/" + mode;
            assertEquals("14", peer.exchange(path, "HEAD", 200, null, ""));
            assertEquals("14", peer.exchange(path, "GET", 200, null, "representation"));
            assertEquals("14", peer.exchange(path, "HEAD", 200, null, ""));
            peer.exchange("/read", "GET", 200, null, "read");
            peer.sameConnection();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void onlySatisfiedPreconditionsReachTheResourceAction() throws Exception {
        try (Peer peer = new Peer()) {
            String path = "/conditional/current";
            String tag = "\"first,tag\"";
            String weakTag = "W/" + tag;
            String older = "Sun, 06 Nov 1994 08:49:36 GMT";
            String current = "Sun, 06 Nov 1994 08:49:37 GMT";

            peer.exchange(path, "PUT", 412, null, "", Map.of("If-Match", weakTag, "If-Unmodified-Since", current));
            peer.exchange(path, "PUT", 412, null, "", Map.of("If-Unmodified-Since", older, "If-None-Match", "\"other\""));
            peer.exchange(path, "PUT", 412, null, "", Map.of("If-Match", tag, "If-None-Match", weakTag));
            peer.exchange(path, "PUT", 412, null, "", Map.of("If-None-Match", "*"));
            peer.exchange("/conditional/absent", "PUT", 412, null, "", Map.of("If-Match", "*"));
            peer.exchange("/conditional/missing", "GET", 404, null, "", Map.of("If-Match", "*"));
            assertEquals(0, peer.writes.get());

            peer.exchange(path, "HEAD", 304, null, "", Map.of("If-None-Match", ", \"second\", " + weakTag + ","));
            peer.exchange(path, "GET", 304, null, "", Map.of("If-Modified-Since", current));
            peer.exchange(path, "GET", 200, null, "current", Map.of("If-None-Match", "\"other\"", "If-Modified-Since", current));
            peer.exchange(path, "GET", 200, null, "current", Map.of("If-Modified-Since", current + ", " + current));
            peer.exchange("/conditional/unknown-date", "GET", 200, null, "current", Map.of("If-Modified-Since", current));

            peer.exchange(path, "PUT", 200, null, "", Map.of("If-Match", tag, "If-Unmodified-Since", older, "If-Modified-Since", current));
            peer.exchange(path, "PUT", 200, null, "", Map.of("If-Unmodified-Since", "invalid", "If-None-Match", "\"other\""));
            peer.exchange("/conditional/absent", "PUT", 201, null, "", Map.of("If-None-Match", "*"));
            assertEquals(3, peer.writes.get());
        }
    }

    private final class Peer implements AutoCloseable {
        private final boolean                  secure     = !StringUtils.equals(transport, "TCP");
        private final boolean                  http2      = StringUtils.equals(version, "HTTP/2.0");
        private final NetaHttpServer           server     = new NetaHttpServer().http2(true);
        private final AtomicInteger            reads      = new AtomicInteger();
        private final AtomicInteger            writes     = new AtomicInteger();
        private final AtomicInteger            rejections = new AtomicInteger();
        private final List<okhttp3.Connection> acquired   = new CopyOnWriteArrayList<>();
        private       HttpClient               jetty;
        private       Connection               connection;
        private       OkHttpClient             okhttp;
        private       Socket                   rawSocket;
        private final NetListen                listener;

        private Peer() throws Exception {
            this(false);
        }

        private Peer(boolean preserveMethod) throws Exception {
            this.server.addServlet("/read", new HttpServlet() {
                @Override
                protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                    reads.incrementAndGet();
                    response.write("read");
                }
            });
            this.server.addServlet("/write", new HttpServlet() {
                @Override
                protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                    writes.incrementAndGet();
                    response.write("write");
                }
            });

            this.server.addServlet("/conditional/*", new HttpServlet() {
                private final HttpDate lastModified = HttpDate.parse("Sun, 06 Nov 1994 08:49:37 GMT");
                private final String   tag          = "\"first,tag\"";

                @Override
                protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                    if (StringUtils.endsWith(request.getRequestURI(), "/missing")) {
                        response.setStatus(404);
                        return;
                    }
                    HttpDate modified = StringUtils.endsWith(request.getRequestURI(), "/unknown-date") ? null : this.lastModified;
                    response.setHeader("ETag", this.tag);
                    if (this.checkPreconditions(request, response, true, this.tag, modified)) {
                        response.write("current");
                    }
                }

                @Override
                protected void doPut(ServletRequest request, ServletResponse response) {
                    boolean exists = !StringUtils.endsWith(request.getRequestURI(), "/absent");
                    if (this.checkPreconditions(request, response, exists, this.tag, this.lastModified)) {
                        writes.incrementAndGet();
                        response.setStatus(exists ? 200 : 201);
                    }
                }
            });

            this.server.addServlet("/empty", new HttpServlet() {
            });
            this.server.addServlet("/deny/*", new HttpServlet() {
                @Override
                public void service(ServletRequest request, ServletResponse response) throws IOException {
                    String path = request.getRequestURI();
                    String allow = StringUtils.substringAfterLast(path, "/");
                    if (StringUtils.equals(allow, "empty")) {
                        response.setHeader("aLLoW", "");
                    } else if (StringUtils.equals(allow, "invalid")) {
                        response.setHeader("aLLoW", "GET POST");
                    } else if (StringUtils.equals(allow, "dynamic")) {
                        String method = request.getMethod();
                        if (StringUtils.equals(method, "POST") || StringUtils.equals(method, "X-FIXTURE")) {
                            response.write("allowed");
                            return;
                        }
                        response.setHeader("aLLoW", "POST, X-FIXTURE");
                    }

                    rejections.incrementAndGet();
                    if (StringUtils.startsWith(path, "/deny/error/")) {
                        response.sendError(405, "method disabled");
                    } else {
                        response.setStatus(405);
                        if (StringUtils.startsWith(path, "/deny/streaming/")) {
                            response.startStreaming();
                        }
                        response.write("method disabled");
                    }
                }
            });
            this.server.addServlet("/post-status/*", new HttpServlet() {
                @Override
                protected void doGet(ServletRequest request, ServletResponse response) {
                    if (StringUtils.equals(request.getHeader("If-None-Match"), "\"current\"")) {
                        response.setHeader("ETag", "\"current\"");
                        response.setStatus(304);
                    } else if (StringUtils.equals(request.getHeader("Range"), "bytes=10-20")) {
                        response.setHeader("Content-Range", "bytes */7");
                        response.setStatus(416);
                    }
                }

                @Override
                protected void doPost(ServletRequest request, ServletResponse response) {
                    writes.incrementAndGet();
                    response.setStatus(Integer.parseInt(StringUtils.substringAfterLast(request.getRequestURI(), "/")));
                }

                @Override
                protected void doPut(ServletRequest request, ServletResponse response) {
                    writes.incrementAndGet();
                    response.setStatus(StringUtils.equals(request.getHeader("If-None-Match"), "\"current\"") ? 412 : 304);
                }

                @Override
                protected void doDelete(ServletRequest request, ServletResponse response) {
                    writes.incrementAndGet();
                    response.setStatus(304);
                }
            });
            this.server.addServlet("/metadata/*", new HttpServlet() {
                @Override
                public void service(ServletRequest request, ServletResponse response) throws IOException {
                    switch (request.getRequestURI()) {
                        case "/metadata/header":
                            response.setHeader("content-length", "14");
                            break;
                        case "/metadata/setter":
                            response.setContentLength(14);
                            break;
                        case "/metadata/setter-then-header":
                            response.setContentLength(99);
                            response.setHeader("CONTENT-LENGTH", "14");
                            break;
                        case "/metadata/header-then-setter":
                            response.setHeader("Content-Length", "99");
                            response.setContentLength(14);
                            break;
                        default:
                            throw new AssertionError(request.getRequestURI());
                    }
                    if (StringUtils.equals(request.getMethod(), "GET")) {
                        response.write("representation");
                    }
                }
            });

            this.server.addFilter("/*", (request, response, chain) -> {
                response.setHeader("X-Observed-Method", request.getMethod());
                response.setHeader("X-Observed-Version", request.getProtocol());
                response.setHeader("X-Observed-Secure", Boolean.toString(request.isSecure()));
                if (StringUtils.equals("HTTP/1.0", request.getProtocol())) {
                    response.setHeader("Connection", "keep-alive");
                }
                chain.doFilter(request, response);
            });
            if (this.secure) {
                SslConfig config = new SslConfig();
                config.setSslContext(tls.server);
                config.setProtocols(new String[] { transport });
                this.server.ssl(config);
            }
            try {
                this.listener = ServletTestTransport.start(this.server, this.secure);
                if (this.http2) {
                    OkHttpClient.Builder builder = new OkHttpClient.Builder().retryOnConnectionFailure(false).connectTimeout(5, TimeUnit.SECONDS).readTimeout(5, TimeUnit.SECONDS).callTimeout(5, TimeUnit.SECONDS).eventListener(new okhttp3.EventListener() {
                        @Override
                        public void connectionAcquired(okhttp3.Call call, okhttp3.Connection connection) {
                            acquired.add(connection);
                        }
                    });
                    if (this.secure) {
                        builder.sslSocketFactory(tls.client.getSocketFactory(), tls.trustManager).connectionSpecs(List.of(new ConnectionSpec.Builder(ConnectionSpec.MODERN_TLS).tlsVersions(transport).build())).protocols(List.of(Protocol.HTTP_2, Protocol.HTTP_1_1));
                    } else {
                        builder.protocols(List.of(Protocol.H2_PRIOR_KNOWLEDGE));
                    }
                    this.okhttp = builder.build();
                } else if (preserveMethod) {
                    // Jetty's high-level request API uppercases methods before sending.
                    this.rawSocket = this.secure ? tls.client.getSocketFactory().createSocket("localhost", this.listener.getListenPort()) : new Socket("localhost", this.listener.getListenPort());
                    this.rawSocket.setSoTimeout(5000);
                    this.rawSocket.setTcpNoDelay(true);
                    if (this.rawSocket instanceof SSLSocket ssl) {
                        ssl.setEnabledProtocols(new String[] { transport });
                        SSLParameters parameters = ssl.getSSLParameters();
                        parameters.setEndpointIdentificationAlgorithm("HTTPS");
                        parameters.setApplicationProtocols(new String[] { "http/1.1" });
                        ssl.setSSLParameters(parameters);
                        ssl.startHandshake();

                        assertEquals(transport, ssl.getSession().getProtocol());
                        assertEquals("http/1.1", ssl.getApplicationProtocol());
                    }
                } else {
                    SslContextFactory.Client ssl = new SslContextFactory.Client();
                    ssl.setSslContext(tls.client);
                    ssl.setEndpointIdentificationAlgorithm("HTTPS");
                    if (this.secure) {
                        ssl.setIncludeProtocols(transport);
                    }
                    this.jetty = new HttpClient(ssl);
                    this.jetty.start();
                    Promise.Completable<Connection> connected = new Promise.Completable<>();
                    this.jetty.getDestination(this.secure ? "https" : "http", "localhost", this.listener.getListenPort()).newConnection(connected);
                    this.connection = connected.get(5, TimeUnit.SECONDS);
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

        private String exchange(String path, String method, int status, String allow, String body) throws Exception {
            return exchange(path, method, status, allow, body, Map.of());
        }

        private String exchange(String path, String method, int status, String allow, String body, Map<String, String> fields) throws Exception {
            String url = (this.secure ? "https" : "http") + "://localhost:" + this.listener.getListenPort() + path;
            if (this.http2) {
                RequestBody content = StringUtils.equals(method, "POST") || StringUtils.equals(method, "PUT") || StringUtils.equals(method, "PATCH") ? RequestBody.create(new byte[0], null) : null;
                okhttp3.Request.Builder request = new okhttp3.Request.Builder().url(url).method(method, content);
                fields.forEach(request::header);

                try (okhttp3.Response response = this.okhttp.newCall(request.build()).execute()) {
                    assertEquals(this.secure ? Protocol.HTTP_2 : Protocol.H2_PRIOR_KNOWLEDGE, response.protocol());
                    if (this.secure) {
                        assertNotNull(response.handshake());
                        assertEquals(transport, response.handshake().tlsVersion().javaName());
                    }

                    String text = response.body().string();
                    assertEquals(status, response.code(), text);
                    assertEquals(allow, response.header("Allow"));
                    assertEquals(method, response.header("X-Observed-Method"));
                    assertEquals(version, response.header("X-Observed-Version"));
                    assertEquals(Boolean.toString(this.secure), response.header("X-Observed-Secure"));
                    if (body != null) {
                        assertEquals(body, text);
                    }
                    return response.header("Content-Length");
                }
            } else if (this.rawSocket != null) {
                ParsedResponse response = rawExchange(path, method);
                assertEquals(version, response.version.toString());
                assertEquals(method, response.headers.get("X-Observed-Method"));
                assertEquals(status, response.status, response.body());
                assertEquals(allow, response.headers.get("Allow"));
                assertEquals(version, response.headers.get("X-Observed-Version"));
                assertEquals(Boolean.toString(this.secure), response.headers.get("X-Observed-Secure"));
                if (body != null) {
                    assertEquals(body, response.body());
                }
                return response.headers.get("Content-Length");
            } else {
                HttpVersion wireVersion = StringUtils.equals(version, "HTTP/1.0") ? HttpVersion.HTTP_1_0 : HttpVersion.HTTP_1_1;
                Request request = this.jetty.newRequest(url).method(method).version(wireVersion).header("Connection", "keep-alive").timeout(5, TimeUnit.SECONDS);
                fields.forEach(request::header);
                assertEquals(method, request.getMethod(), "Jetty must not normalize the method under test");

                FutureResponseListener pending = new FutureResponseListener(request);
                this.connection.send(request, pending);
                ContentResponse response = pending.get(5, TimeUnit.SECONDS);
                assertEquals(wireVersion, response.getVersion());
                assertEquals(status, response.getStatus(), response.getContentAsString());
                assertEquals(allow, response.getHeaders().get("Allow"));
                assertEquals(method, response.getHeaders().get("X-Observed-Method"));
                assertEquals(version, response.getHeaders().get("X-Observed-Version"));
                assertEquals(Boolean.toString(this.secure), response.getHeaders().get("X-Observed-Secure"));
                if (body != null) {
                    assertEquals(body, response.getContentAsString());
                }
                return response.getHeaders().get("Content-Length");
            }
        }

        private void assertRejected(String path, String method, int status) throws Exception {
            if (this.http2) {
                // Drive one socket directly so the high-level client's cancellation policy cannot select a second connection.
                try (Socket socket = this.secure ? tls.client.getSocketFactory().createSocket() : new Socket()) {
                    socket.connect(new InetSocketAddress("localhost", this.listener.getListenPort()), 5000);
                    socket.setSoTimeout(5000);
                    if (socket instanceof SSLSocket encrypted) {
                        SSLParameters parameters = encrypted.getSSLParameters();
                        parameters.setProtocols(new String[] { transport });
                        parameters.setApplicationProtocols(new String[] { "h2" });
                        parameters.setEndpointIdentificationAlgorithm("HTTPS");
                        encrypted.setSSLParameters(parameters);
                        encrypted.startHandshake();
                        assertEquals("h2", encrypted.getApplicationProtocol());
                        assertEquals(transport, encrypted.getSession().getProtocol());
                    }
                    socket.setSoTimeout(0);
                    try (Http2Connection wire = new Http2Connection.Builder(true, TaskRunner.INSTANCE).socket(socket, "localhost").build()) {
                        wire.start();
                        Http2Stream rejected = this.h2Request(wire, path, method);
                        StreamResetException failure = assertThrows(StreamResetException.class, rejected::takeHeaders);
                        assertEquals(ErrorCode.CANCEL, failure.errorCode);

                        Http2Stream healthy = this.h2Request(wire, "/read", "GET");
                        assertEquals("200", healthy.takeHeaders().get(":status"));
                        try (BufferedSource responseBody = Okio.buffer(healthy.getSource())) {
                            assertEquals("read", responseBody.readUtf8());
                        }
                    }
                }
            } else {
                ExecutionException failure = assertThrows(ExecutionException.class, () -> exchange(path, method, status, null, null));
                assertInstanceOf(IOException.class, failure.getCause());
            }
        }

        private Http2Stream h2Request(Http2Connection wire, String path, String method) throws IOException {
            List<Header> fields = List.of(new Header(":method", method), new Header(":scheme", this.secure ? "https" : "http"), new Header(":authority", "localhost:" + this.listener.getListenPort()), new Header(":path", path));
            Http2Stream stream = wire.newStream(fields, false);
            stream.readTimeout().timeout(5, TimeUnit.SECONDS);
            wire.flush();
            return stream;
        }

        private void sameConnection() {
            if (this.http2) {
                assertTrue(this.acquired.size() > 1);
                for (okhttp3.Connection next : this.acquired) {
                    assertSame(this.acquired.get(0), next);
                }
            } else if (this.rawSocket != null) {
                assertFalse(this.rawSocket.isClosed());
            } else {
                assertNotNull(this.connection);
                assertFalse(this.connection.isClosed());
            }
        }

        @Override
        public void close() throws Exception {
            try {
                if (this.rawSocket != null) {
                    this.rawSocket.close();
                }
                if (this.connection != null) {
                    this.connection.close();
                }
                if (this.jetty != null) {
                    this.jetty.stop();
                }
                if (this.okhttp != null) {
                    this.okhttp.dispatcher().cancelAll();
                    this.okhttp.connectionPool().evictAll();
                    this.okhttp.dispatcher().executorService().shutdownNow();
                }
            } finally {
                this.server.stop();
            }
        }

        private ParsedResponse rawExchange(String path, String method) throws IOException {
            byte[] request = (method + " " + path + " " + version + "\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n").getBytes(StandardCharsets.US_ASCII);
            for (int i = 0; i < request.length; i += 7) {
                this.rawSocket.getOutputStream().write(request, i, Math.min(7, request.length - i));
            }
            this.rawSocket.getOutputStream().flush();

            ParsedResponse response = new ParsedResponse();
            HttpParser parser = new HttpParser(response);
            byte[] input = new byte[257];

            while (!response.complete) {
                int count = this.rawSocket.getInputStream().read(input);
                assertTrue(count >= 0, "premature response EOF");
                ByteBuffer bytes = ByteBuffer.wrap(input, 0, count);
                while (bytes.hasRemaining() && !response.complete) {
                    int before = bytes.position();
                    parser.parseNext(bytes);
                    assertTrue(bytes.position() > before, "Jetty parser made no progress");
                }
                assertFalse(bytes.hasRemaining(), "unexpected bytes after response");
            }

            return response;
        }
    }

    private static final class ParsedResponse implements HttpParser.ResponseHandler {
        private final ByteArrayOutputStream content = new ByteArrayOutputStream();
        private final HttpFields            headers = new HttpFields();
        private       HttpVersion           version;
        private       int                   status;
        private       boolean               complete;

        private String body() {
            return this.content.toString(StandardCharsets.UTF_8);
        }

        @Override
        public boolean startResponse(HttpVersion version, int status, String reason) {
            this.version = version;
            this.status = status;
            return false;
        }

        @Override
        public void parsedHeader(HttpField field) {
            this.headers.add(field);
        }

        @Override
        public boolean headerComplete() {
            return false;
        }

        @Override
        public boolean content(ByteBuffer content) {
            byte[] bytes = new byte[content.remaining()];
            content.get(bytes);
            this.content.write(bytes, 0, bytes.length);
            return false;
        }

        @Override
        public boolean contentComplete() {
            return false;
        }

        @Override
        public boolean messageComplete() {
            this.complete = true;
            return true;
        }

        @Override
        public void earlyEOF() {
            fail("truncated response");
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
