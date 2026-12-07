/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.*;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetListen;
import net.hasor.nhttp.server.*;
import okhttp3.Headers;
import okhttp3.internal.http.StatusLine;
import okhttp3.internal.http1.HeadersReader;
import okhttp3.internal.http2.*;
import okio.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "body={0}, async={1}", quoteTextArguments = false)
@MethodSource("parameters")
public class ServletH2cOwnershipInteropTest {

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[][] { { "", false }, { "payload", false }, { "", true }, { "payload", true } });
    }

    private final String  payload;
    private final boolean async;

    public ServletH2cOwnershipInteropTest(String payload, boolean async) {
        this.payload = payload;
        this.async = async;
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void upgradedRequestMetadataSurvivesBodyConsumption() throws Exception {
        verifyMetadata(false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void failedUpgradedRequestPreservesMetadataForErrorHandling() throws Exception {
        verifyMetadata(true);
    }

    @Test
    @Timeout(value = 15, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void waitingUpgradePeerReceivesContinueBeforeItSendsTheBody() throws Exception {
        String body = upgradeBody();
        try (NativeUpgrade peer = new NativeUpgrade(body.length())) {
            peer.write(peer.upgradeHead("Content-Length: " + body.length()));
            peer.assertContinue();
            assertEquals(0, peer.uploads.get(), "the servlet must wait for the upgraded request");

            peer.write(body);
            peer.assertUpgradeAndReuse(body);
        }
    }

    @Test
    @Timeout(value = 15, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void eagerUpgradeBodyStillReceivesContinueBeforeSwitchingProtocols() throws Exception {
        String body = upgradeBody();
        try (NativeUpgrade peer = new NativeUpgrade(body.length())) {
            peer.write(peer.upgradeHead("Content-Length: " + body.length()) + body);
            peer.assertContinue();
            peer.assertUpgradeAndReuse(body);
        }
    }

    @Test
    @Timeout(value = 15, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void declaredOversizeIsRejectedBeforeTheUpgradePeerSendsItsBody() throws Exception {
        int limit = upgradeBody().length();
        try (NativeUpgrade peer = new NativeUpgrade(limit)) {
            peer.write(peer.upgradeHead("Content-Length: " + (limit + 1)));
            peer.assertRejected();
        }
    }

    @Test
    @Timeout(value = 15, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void fragmentedChunkedBodyIsPromotedOnceAfterContinue() throws Exception {
        String body = upgradeBody();
        try (NativeUpgrade peer = new NativeUpgrade(body.length())) {
            peer.write(peer.upgradeHead("Transfer-Encoding: chunked"));
            peer.assertContinue();

            peer.write("1\r\n" + body.charAt(0) + "\r\n" + Integer.toHexString(body.length() - 1) + "\r\n");
            peer.assertWaitingForBody();
            assertEquals(0, peer.uploads.get());

            peer.write(body.substring(1) + "\r\n0\r\n\r\n");
            peer.assertUpgradeAndReuse(body);
        }
    }

    @Test
    @Timeout(value = 15, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void cumulativeChunkLimitRejectsBeforeAnUpgradeOrATerminalChunk() throws Exception {
        String body = upgradeBody();
        try (NativeUpgrade peer = new NativeUpgrade(body.length())) {
            peer.write(peer.upgradeHead("Transfer-Encoding: chunked"));
            peer.assertContinue();

            peer.write(Integer.toHexString(body.length()) + "\r\n" + body + "\r\n");
            peer.assertWaitingForBody();
            peer.write("1\r\nx\r\n");

            peer.assertRejected();
        }
    }

    private String upgradeBody() {
        return this.payload.isEmpty() ? "ab" : this.payload;
    }

    private final class NativeUpgrade implements AutoCloseable, Http2Reader.Handler {
        private final NetaHttpServer                 server;
        private final Socket                         socket       = new Socket();
        private final AtomicInteger                  uploads      = new AtomicInteger();
        private final AtomicInteger                  probes       = new AtomicInteger();
        private final AtomicReference<SocketAddress> uploadPeer   = new AtomicReference<>();
        private final AtomicReference<SocketAddress> probePeer    = new AtomicReference<>();
        private final BufferedSource                 source;
        private final BufferedSink                   sink;
        private final String                         authority;
        private final Buffer                         responseBody = new Buffer();
        private       Http2Writer                    writer;
        private       String                         responseStatus;
        private       int                            responseStream;
        private       boolean                        ended;

        private NativeUpgrade(int bodyLimit) throws Exception {
            this.server = new NetaHttpServer().http2(true).maxContentLength(bodyLimit);
            this.server.addServlet("/upload", new HttpServlet() {
                @Override
                protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                    uploads.incrementAndGet();
                    uploadPeer.set(request.getRemoteAddress());
                    String body = request.getBodyAsString();
                    AsyncContext owner = async ? request.startAsync() : null;
                    response.write(request.getProtocol() + "|" + body);
                    if (owner != null) {
                        owner.complete();
                    }
                }
            });
            this.server.addServlet("/probe", new HttpServlet() {
                @Override
                protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                    probes.incrementAndGet();
                    probePeer.set(request.getRemoteAddress());
                    response.write("reused");
                }
            });

            try {
                NetListen listener = ServletTestTransport.start(this.server, false);
                int port = listener.getListenPort();
                this.socket.connect(new InetSocketAddress("127.0.0.1", port), 5000);
                this.socket.setSoTimeout(5000);
                this.authority = "127.0.0.1:" + port;
                this.source = Okio.buffer(Okio.source(this.socket));
                this.sink = Okio.buffer(Okio.sink(this.socket));
            } catch (Exception | Error failure) {
                try {
                    this.close();
                } catch (Exception cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }

        private String upgradeHead(String framing) {
            return "POST /upload HTTP/1.1\r\nHost: " + this.authority + "\r\nConnection: Upgrade, HTTP2-Settings\r\n" + "Upgrade: h2c\r\nHTTP2-Settings: AAIAAAAA\r\nExpect: 100-continue\r\n" + framing + "\r\n\r\n";
        }

        private void write(String wire) throws IOException {
            this.sink.writeUtf8(wire);
            this.sink.flush();
        }

        private Headers readHead(int expectedStatus) throws IOException {
            HeadersReader reader = new HeadersReader(this.source);
            assertEquals(expectedStatus, StatusLine.Companion.parse(reader.readLine()).code);
            return reader.readHeaders();
        }

        private void assertContinue() throws IOException {
            Headers headers = this.readHead(100);
            assertNull(headers.get("Content-Length"));
            assertNull(headers.get("Transfer-Encoding"));
        }

        private void assertWaitingForBody() throws IOException {
            this.socket.setSoTimeout(250);
            try {
                assertThrows(SocketTimeoutException.class, this.source::readByte);
            } finally {
                this.socket.setSoTimeout(5000);
            }
        }

        private void assertRejected() throws IOException {
            Headers headers = this.readHead(413);
            assertNull(headers.get("Upgrade"));
            assertEquals(1, headers.values("Date").size());
            assertEquals("close", headers.get("Connection"));
            assertEquals(0, this.uploads.get());
        }

        private void assertUpgradeAndReuse(String expectedBody) throws IOException {
            assertEquals("h2c", this.readHead(101).get("Upgrade"));
            Http2Reader reader = new Http2Reader(this.source, true);
            this.writer = new Http2Writer(this.sink, true);
            this.writer.connectionPreface();
            this.writer.settings(new Settings().set(Settings.ENABLE_PUSH, 0));
            this.writer.flush();
            this.assertStreamResponse(reader, 1, "HTTP/2.0|" + expectedBody);

            List<Header> request = List.of(new Header(":method", "GET"), new Header(":scheme", "http"), new Header(":authority", this.authority), new Header(":path", "/probe"));
            this.writer.headers(true, 3, request);
            this.writer.flush();
            this.assertStreamResponse(reader, 3, "reused");
            assertEquals(1, this.uploads.get());
            assertEquals(1, this.probes.get());
            assertNotNull(this.uploadPeer.get());
            assertEquals(this.uploadPeer.get(), this.probePeer.get());
        }

        private void assertStreamResponse(Http2Reader reader, int stream, String body) throws IOException {
            this.responseStream = stream;
            this.responseStatus = null;
            this.ended = false;
            for (int frames = 0; !this.ended; frames++) {
                assertTrue(frames < 100, "unexpected excess of HTTP/2 control frames");
                assertTrue(reader.nextFrame(false, this), "unexpected EOF on HTTP/2 stream " + stream);
            }
            assertEquals("200", this.responseStatus);
            assertEquals(body, this.responseBody.readUtf8());
        }

        @Override
        public void headers(boolean end, int stream, int associated, List<Header> fields) {
            assertEquals(this.responseStream, stream);
            for (Header field : fields) {
                if (StringUtils.equals(":status", field.name.utf8())) {
                    this.responseStatus = field.value.utf8();
                }
            }
            this.ended = end;
        }

        @Override
        public void data(boolean end, int stream, BufferedSource source, int length) throws IOException {
            assertEquals(this.responseStream, stream);
            this.responseBody.write(source.readByteArray(length));
            this.ended = end;
        }

        @Override
        public void settings(boolean clear, Settings settings) {
            try {
                this.writer.applyAndAckSettings(settings);
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        }

        @Override
        public void goAway(int last, ErrorCode code, ByteString debug) {
            fail("unexpected GOAWAY: " + code);
        }

        @Override
        public void rstStream(int stream, ErrorCode code) {
            fail("unexpected stream reset: " + stream + ": " + code);
        }

        @Override
        public void ping(boolean ack, int first, int second) {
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
            fail("unexpected server push");
        }

        @Override
        public void alternateService(int stream, String origin, ByteString protocol, String host, int port, long age) {
        }

        @Override
        public void close() throws IOException {
            try {
                this.socket.close();
            } finally {
                this.server.stop();
            }
        }
    }

    private void verifyMetadata(boolean fail) throws Exception {
        ExecutorService workers = Executors.newSingleThreadExecutor();
        ExecutorService clientWorkers = Executors.newCachedThreadPool();
        CompletableFuture<List<String>> observed = new CompletableFuture<>();
        CompletableFuture<List<String>> completion = new CompletableFuture<>();
        CompletableFuture<List<String>> error = new CompletableFuture<>();
        AtomicReference<ServletRequest> served = new AtomicReference<>();
        AtomicReference<SocketAddress> peer = new AtomicReference<>();
        AtomicReference<ByteBuf> body = new AtomicReference<>();
        NetaHttpServer server = new NetaHttpServer().http2(true).executor(workers);
        server.addServlet("/upload", new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                served.set(request);
                peer.set(request.getRemoteAddress());
                String content = request.getBodyAsString();
                body.set(request.getBody());
                observed.complete(snapshot(request, content));
                AsyncContext owner = async ? request.startAsync() : null;
                if (owner != null) {
                    owner.addListener(new AsyncListener() {
                        @Override
                        public void onComplete(AsyncContext context) {
                            completion.complete(snapshot(request, content));
                        }
                    });
                }
                if (fail) {
                    throw new IllegalStateException("application failure after reading body");
                }

                response.write("accepted");
                if (owner != null) {
                    owner.complete();
                }
            }
        });
        server.errorHandler((status, message, cause, request, response) -> {
            error.complete(snapshot(request, request.getBodyAsString()));
            response.setStatus(status);
            response.write("fallback");
        });

        server.addServlet("/probe", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                assertEquals(peer.get(), request.getRemoteAddress(), "the next request must reuse the upgraded connection");
                response.write("reused");
            }
        });
        CompletableFuture<HttpResponse<String>> call = null;
        try {
            NetListen listener = ServletTestTransport.start(server, false);

            String origin = "http://127.0.0.1:" + listener.getListenPort();
            HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_2).executor(clientWorkers).connectTimeout(Duration.ofSeconds(3)).build();
            call = client.sendAsync(HttpRequest.newBuilder(URI.create(origin + "/upload?key=value")).timeout(Duration.ofSeconds(8)).header("X-Metadata", "retained").POST(HttpRequest.BodyPublishers.ofString(this.payload)).build(), HttpResponse.BodyHandlers.ofString());
            List<String> expected = List.of("HTTP/2.0", "POST", "/upload?key=value", "retained", this.payload);
            assertEquals(expected, observed.get(5, TimeUnit.SECONDS), "reading the body destroyed request metadata");
            HttpResponse<String> response = call.get(5, TimeUnit.SECONDS);
            assertEquals(HttpClient.Version.HTTP_2, response.version());
            assertEquals(fail ? 500 : 200, response.statusCode());
            assertEquals(fail ? "fallback" : "accepted", response.body());

            if (fail) {
                assertEquals(expected, error.get(3, TimeUnit.SECONDS));
            }
            if (this.async) {
                assertEquals(expected, completion.get(3, TimeUnit.SECONDS));
            }
            workers.submit(() -> {
            }).get(3, TimeUnit.SECONDS);

            assertFalse(served.get().getHeaderNames().iterator().hasNext(), "completed request retained its headers");
            if (body.get() != null) {
                assertEquals(0, body.get().refCnt());
            }
            HttpResponse<String> probe = client.send(HttpRequest.newBuilder(URI.create(origin + "/probe")).timeout(Duration.ofSeconds(5)).build(), HttpResponse.BodyHandlers.ofString());
            assertEquals(HttpClient.Version.HTTP_2, probe.version());
            assertEquals(200, probe.statusCode());
            assertEquals("reused", probe.body());
        } finally {
            if (call != null) {
                call.cancel(true);
            }
            server.stop();
            workers.shutdownNow();
            clientWorkers.shutdownNow();

            assertTrue(workers.awaitTermination(3, TimeUnit.SECONDS));
            assertTrue(clientWorkers.awaitTermination(3, TimeUnit.SECONDS));
        }
    }

    private static List<String> snapshot(ServletRequest request, String body) {
        return Arrays.asList(request.getProtocol(), request.getMethod(), request.getRequestURI(), request.getHeader("X-Metadata"), body);
    }
}
