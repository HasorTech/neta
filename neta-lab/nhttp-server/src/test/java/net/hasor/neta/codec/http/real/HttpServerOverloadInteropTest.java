/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.X509TrustManager;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.*;
import net.hasor.nhttp.server.connector.BackpressureStrategy;
import okhttp3.*;
import org.eclipse.jetty.http.BadMessageException;
import org.eclipse.jetty.http.HttpField;
import org.eclipse.jetty.http.HttpParser;
import org.eclipse.jetty.http.HttpVersion;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "transport={0}", quoteTextArguments = false)
@MethodSource("parameters")
public class HttpServerOverloadInteropTest {
    private static SSLContext       serverTls;
    private static SSLContext       clientTls;
    private static X509TrustManager trustManager;

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[][] { { "TCP" }, { "TLSv1.2" }, { "TLSv1.3" } });
    }

    private final String transport;

    public HttpServerOverloadInteropTest(String transport) {
        this.transport = transport;
    }

    @BeforeAll
    public static void pinLoopbackCertificate() throws Exception {
        ServletInteropTls tls = ServletInteropTls.create();
        serverTls = tls.server;
        clientTls = tls.client;
        trustManager = tls.trustManager;
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http10RejectionFollowsThePendingResponseBeforeEof() throws Exception {
        http1Exchange("HTTP/1.0", Rejection.ADMISSION);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http11RejectionFollowsThePendingResponseBeforeEof() throws Exception {
        http1Exchange("HTTP/1.1", Rejection.ADMISSION);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http10HeaderLimitRejectionFollowsThePendingResponse() throws Exception {
        http1Exchange("HTTP/1.0", Rejection.HEADER_LIMIT);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http11HeaderLimitRejectionFollowsThePendingResponse() throws Exception {
        http1Exchange("HTTP/1.1", Rejection.HEADER_LIMIT);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http10ExpectationRejectionFollowsThePendingResponse() throws Exception {
        http1Exchange("HTTP/1.0", Rejection.EXPECTATION);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http11ExpectationRejectionFollowsThePendingResponse() throws Exception {
        http1Exchange("HTTP/1.1", Rejection.EXPECTATION);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http11TransferCodingRejectionDoesNotSendAnEarlyContinue() throws Exception {
        http1Exchange("HTTP/1.1", Rejection.TRANSFER_CODING);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http11OptimisticTransferCodingRejectionDiscardsTheSuccessor() throws Exception {
        http1Exchange("HTTP/1.1", Rejection.TRANSFER_CODING_OPTIMISTIC);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http10TransferCodingFramingFailureStillFollowsThePendingResponse() throws Exception {
        http1Exchange("HTTP/1.0", Rejection.TRANSFER_CODING_INVALID);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http10BodyQueueRejectionFollowsThePendingResponse() throws Exception {
        http1Exchange("HTTP/1.0", Rejection.BODY_QUEUE);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http11BodyQueueRejectionFollowsThePendingResponse() throws Exception {
        http1Exchange("HTTP/1.1", Rejection.BODY_QUEUE);
    }

    private void http1Exchange(String version, Rejection rejection) throws Exception {
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        CompletableFuture<AsyncContext> pending = new CompletableFuture<>();
        CompletableFuture<AsyncContext> fillerPending = new CompletableFuture<>();
        HeldRequests held = new HeldRequests();
        AtomicInteger rejectedDispatches = new AtomicInteger();
        NetaHttpServer server = new NetaHttpServer().http2(true).maxContentLength(rejection == Rejection.HEADER_LIMIT ? 2 : 0).maxChunkSize(rejection == Rejection.BODY_QUEUE ? 1 : 8192).bodyQueueCapacity(rejection == Rejection.BODY_QUEUE ? 1 : 64).backpressureStrategy(BackpressureStrategy.FAST_FAIL);
        if (rejection == Rejection.ADMISSION) {
            server.maxConcurrentRequests(2);
        }
        if (secure) {
            SslConfig ssl = new SslConfig();
            ssl.setSslContext(serverTls);
            ssl.setProtocols(new String[] { this.transport });
            server.ssl(ssl);
        }

        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                if (StringUtils.equals(request.getRequestURI(), "/head")) {
                    response.setHeader("Connection", "keep-alive");
                    response.write("first response");
                    pending.complete(held.start(request));
                } else if (StringUtils.equals(request.getRequestURI(), "/hold")) {
                    fillerPending.complete(held.start(request));
                } else {
                    if (StringUtils.equals(request.getRequestURI(), "/rejected")) {
                        rejectedDispatches.incrementAndGet();
                    }
                    held.start(request);
                }
            }

            @Override
            protected void doPost(ServletRequest request, ServletResponse response) {
                rejectedDispatches.incrementAndGet();
            }
        });
        try {
            NetListen listener = ServletTestTransport.start(server, secure);
            try (Socket socket = secure ? clientTls.getSocketFactory().createSocket() : new Socket(); Socket filler = rejection != Rejection.ADMISSION ? null : secure ? clientTls.getSocketFactory().createSocket() : new Socket()) {
                this.connectHttp1(socket, listener.getListenPort());
                socket.getOutputStream().write(("GET /head " + version + "\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
                socket.getOutputStream().flush();
                AsyncContext first = pending.get(5, TimeUnit.SECONDS);
                if (filler != null) {
                    this.connectHttp1(filler, listener.getListenPort());
                    filler.getOutputStream().write(("GET /hold " + version + "\r\nHost: localhost\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
                    filler.getOutputStream().flush();
                    fillerPending.get(5, TimeUnit.SECONDS);
                }
                String rejectedRequest = switch (rejection) {
                    case ADMISSION -> "GET /rejected " + version + "\r\nHost: localhost\r\n\r\n";
                    case HEADER_LIMIT -> "POST /rejected " + version + "\r\nHost: localhost\r\nContent-Length: 3\r\n\r\n";
                    case EXPECTATION -> "POST /rejected " + version + "\r\nHost: localhost\r\nContent-Length: 1\r\nExpect: unsupported\r\n\r\n";
                    case TRANSFER_CODING, TRANSFER_CODING_INVALID -> "POST /rejected " + version + "\r\nHost: localhost\r\nTransfer-Encoding: gzip, chunked\r\nExpect: 100-continue\r\n\r\n";
                    case TRANSFER_CODING_OPTIMISTIC -> "POST /rejected " + version + "\r\nHost: localhost\r\nTransfer-Encoding: custom, chunked\r\n\r\n1\r\na\r\n0\r\n\r\nGET /rejected " + version + "\r\nHost: localhost\r\n\r\n";
                    case BODY_QUEUE -> "POST /rejected " + version + "\r\nHost: localhost\r\nContent-Length: 2\r\n\r\nab";
                };
                socket.getOutputStream().write(rejectedRequest.getBytes(StandardCharsets.US_ASCII));
                socket.getOutputStream().flush();
                socket.setSoTimeout(500);
                assertThrows(SocketTimeoutException.class, () -> socket.getInputStream().read(), "a response overtook the unfinished head");
                socket.setSoTimeout(5000);
                first.complete();

                Responses responses = new Responses();
                HttpParser parser = new HttpParser(responses);
                byte[] bytes = new byte[7];
                int count;
                while ((count = socket.getInputStream().read(bytes)) != -1) {
                    assertTrue(responses.bodies.size() < 2, "bytes after the final rejection");
                    ByteBuffer data = ByteBuffer.wrap(bytes, 0, count);
                    while (data.hasRemaining()) {
                        int before = data.position();
                        parser.parseNext(data);
                        if (parser.isComplete() && responses.bodies.size() < 2) {
                            parser.reset();
                        }

                        assertFalse(responses.bodies.size() == 2 && data.hasRemaining(), "bytes after the final rejection");
                        assertTrue(data.position() > before, "Jetty parser made no progress");
                    }
                }
                parser.atEOF();
                parser.parseNext(ByteBuffer.allocate(0));
                assertEquals(List.of(200, rejection.status), responses.statuses);
                HttpVersion expectedVersion = StringUtils.equals(version, "HTTP/1.0") ? HttpVersion.HTTP_1_0 : HttpVersion.HTTP_1_1;
                if (rejection == Rejection.TRANSFER_CODING_INVALID) {
                    assertEquals(expectedVersion, responses.versions.get(0));
                    // RFC 9110 6.2 permits a compatible higher minor version on the error response.
                    assertTrue(responses.versions.get(1) == HttpVersion.HTTP_1_0 || responses.versions.get(1) == HttpVersion.HTTP_1_1);
                } else {
                    assertEquals(List.of(expectedVersion, expectedVersion), responses.versions);
                }

                assertEquals(List.of("first response", "<html><body><h1>" + rejection.status + " " + rejection.reason + "</h1></body></html>"), responses.bodies);
                assertEquals(0, rejectedDispatches.get());
            }
        } finally {
            try {
                held.close();
            } finally {
                server.stop();
            }
        }
    }

    private void connectHttp1(Socket socket, int port) throws IOException {
        socket.connect(new InetSocketAddress("localhost", port), 5000);
        socket.setSoTimeout(5000);
        if (socket instanceof SSLSocket ssl) {
            SSLParameters parameters = ssl.getSSLParameters();
            parameters.setEndpointIdentificationAlgorithm("HTTPS");
            parameters.setProtocols(new String[] { this.transport });
            parameters.setApplicationProtocols(new String[] { "http/1.1" });
            ssl.setSSLParameters(parameters);
            ssl.startHandshake();

            assertEquals(this.transport, ssl.getSession().getProtocol());
            assertEquals("http/1.1", ssl.getApplicationProtocol());
        }
    }

    private enum Rejection {
        ADMISSION(503, "Service Unavailable"),
        HEADER_LIMIT(413, "Payload Too Large"),
        EXPECTATION(417, "Expectation Failed"),
        BODY_QUEUE(503, "Service Unavailable"),
        TRANSFER_CODING(501, "Not Implemented"),
        TRANSFER_CODING_OPTIMISTIC(501, "Not Implemented"),
        TRANSFER_CODING_INVALID(400, "Bad Request");

        private final int    status;
        private final String reason;

        Rejection(int status, String reason) {
            this.status = status;
            this.reason = reason;
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rejectedStreamsDoNotCloseTheConnectionOrPreventLaterAdmission() throws Exception {
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        CompletableFuture<AsyncContext> pending = new CompletableFuture<>();
        HeldRequests held = new HeldRequests();
        ExecutorService worker = Executors.newSingleThreadExecutor();
        NetaHttpServer server = new NetaHttpServer().http2(true).maxConcurrentRequests(1).executor(worker);
        if (secure) {
            SslConfig ssl = new SslConfig();
            ssl.setSslContext(serverTls);
            ssl.setProtocols(new String[] { this.transport });
            server.ssl(ssl);
        }

        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                if (StringUtils.equals(request.getRequestURI(), "/hold")) {
                    response.write("held");
                    pending.complete(held.start(request));
                } else {
                    response.write("available");
                }
            }
        });

        List<Connection> connections = new CopyOnWriteArrayList<>();
        OkHttpClient.Builder builder = new OkHttpClient.Builder().retryOnConnectionFailure(false).connectTimeout(5, TimeUnit.SECONDS).readTimeout(5, TimeUnit.SECONDS).callTimeout(8, TimeUnit.SECONDS).eventListener(new EventListener() {
            @Override
            public void connectionAcquired(Call call, Connection connection) {
                connections.add(connection);
            }
        });
        if (secure) {
            builder.sslSocketFactory(clientTls.getSocketFactory(), trustManager).protocols(List.of(Protocol.HTTP_2, Protocol.HTTP_1_1));
            builder.connectionSpecs(List.of(new ConnectionSpec.Builder(ConnectionSpec.MODERN_TLS).tlsVersions(this.transport).build()));
        } else {
            builder.protocols(List.of(Protocol.H2_PRIOR_KNOWLEDGE));
        }
        OkHttpClient client = builder.build();
        try {
            NetListen listener = ServletTestTransport.start(server, secure);
            String url = (secure ? "https" : "http") + "://localhost:" + listener.getListenPort();
            Protocol protocol = secure ? Protocol.HTTP_2 : Protocol.H2_PRIOR_KNOWLEDGE;
            try (HeldHttp2Request filler = new HeldHttp2Request(client, url)) {
                AsyncContext context = pending.get(5, TimeUnit.SECONDS);
                // Once the servlet worker returns, complete() releases the held slot synchronously.
                worker.submit(() -> {
                }).get(5, TimeUnit.SECONDS);
                Request request = new Request.Builder().url(url + "/ok").build();
                for (int i = 0; i < 3; i++) {
                    if (i == 2) {
                        filler.finish(context, protocol);
                    }
                    try (Response response = client.newCall(request).execute()) {
                        assertEquals(protocol, response.protocol());
                        assertEquals(i < 2 ? 503 : 200, response.code());
                        assertNull(response.header("Connection"));
                        assertNull(response.header("Transfer-Encoding"));
                        String body = i < 2 ? "<html><body><h1>503 Service Unavailable</h1></body></html>" : "available";
                        assertEquals(body.length(), response.body().contentLength());
                        assertEquals(body, response.body().string());
                    }
                }
            }

            assertEquals(3, connections.size());
            assertSame(connections.get(0), connections.get(1));
            assertSame(connections.get(0), connections.get(2));
        } finally {
            client.connectionPool().evictAll();
            client.dispatcher().executorService().shutdownNow();
            try {
                held.close();
            } finally {
                try {
                    server.stop();
                } finally {
                    worker.shutdownNow();
                }
            }
        }
    }

    static final class HeldHttp2Request implements AutoCloseable {
        private final OkHttpClient                client;
        private final Call                        call;
        private final CompletableFuture<Protocol> responseProtocol = new CompletableFuture<>();

        HeldHttp2Request(OkHttpClient peer, String url) {
            // An isolated connection pool leaves the peer under test on its own connection.
            this.client = peer.newBuilder().connectionPool(new ConnectionPool()).eventListener(EventListener.NONE).build();
            this.call = this.client.newCall(new Request.Builder().url(url + "/hold").build());
            this.call.enqueue(new Callback() {
                @Override
                public void onFailure(Call call, IOException failure) {
                    responseProtocol.completeExceptionally(failure);
                }

                @Override
                public void onResponse(Call call, Response response) {
                    try (response) {
                        assertEquals(200, response.code());
                        assertEquals("held", response.body().string());
                        responseProtocol.complete(response.protocol());
                    } catch (Throwable failure) {
                        responseProtocol.completeExceptionally(failure);
                    }
                }
            });
        }

        void finish(AsyncContext context, Protocol expectedProtocol) throws Exception {
            context.complete();
            assertEquals(expectedProtocol, this.responseProtocol.get(5, TimeUnit.SECONDS));
        }

        @Override
        public void close() {
            this.call.cancel();
            this.client.connectionPool().evictAll();
        }
    }

    private static final class HeldRequests implements AutoCloseable {
        private final List<AsyncContext> contexts = new ArrayList<>();
        private       boolean            closed;

        private AsyncContext start(ServletRequest request) {
            AsyncContext context = request.startAsync();
            synchronized (this.contexts) {
                if (!this.closed) {
                    this.contexts.add(context);
                    return context;
                }
            }
            context.complete();
            return context;
        }

        @Override
        public void close() {
            List<AsyncContext> pending;
            synchronized (this.contexts) {
                this.closed = true;
                pending = new ArrayList<>(this.contexts);
                this.contexts.clear();
            }
            for (AsyncContext context : pending) {
                context.complete();
            }
        }
    }

    private static final class Responses implements HttpParser.ResponseHandler {
        private final List<Integer>     statuses = new ArrayList<>();
        private final List<HttpVersion> versions = new ArrayList<>();
        private final List<String>      bodies   = new ArrayList<>();
        private final StringBuilder     current  = new StringBuilder();
        private       long              contentLength;

        @Override
        public boolean startResponse(HttpVersion version, int status, String reason) {
            this.statuses.add(status);
            this.versions.add(version);
            this.current.setLength(0);
            this.contentLength = -1;
            return false;
        }

        @Override
        public void parsedHeader(HttpField field) {
            assertFalse(StringUtils.equalsIgnoreCase(field.getName(), "transfer-encoding"), "these bounded responses must not depend on HTTP/1.1 framing");
            if (StringUtils.equalsIgnoreCase(field.getName(), "content-length")) {
                this.contentLength = field.getLongValue();
            }
        }

        @Override
        public boolean content(ByteBuffer bytes) {
            this.current.append(StandardCharsets.US_ASCII.decode(bytes));
            return false;
        }

        @Override
        public boolean messageComplete() {
            assertEquals(this.contentLength, this.current.length());
            this.bodies.add(this.current.toString());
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
            fail("Jetty reported an incomplete response");
        }

        @Override
        public void badMessage(BadMessageException error) {
            throw new AssertionError(error);
        }

        @Override
        public int getHeaderCacheSize() {
            return 0;
        }
    }
}
