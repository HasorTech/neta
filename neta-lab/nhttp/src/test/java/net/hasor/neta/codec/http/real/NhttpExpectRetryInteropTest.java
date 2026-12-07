/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import net.hasor.neta.codec.http.HttpMethod;
import net.hasor.neta.codec.http.HttpVersion;
import net.hasor.neta.http.client.HttpClientCallback;
import net.hasor.neta.http.client.HttpClientConfig;
import net.hasor.neta.http.client.HttpClientResponse;
import net.hasor.neta.http.client.NetaHttpClient;
import net.hasor.nhttp.client.HttpClient;
import net.hasor.nhttp.client.HttpVersionPolicy;
import net.hasor.nhttp.client.Response;
import net.hasor.nhttp.request.ContentBody;
import net.hasor.nhttp.request.Request;
import org.eclipse.jetty.http2.server.HTTP2CServerConnectionFactory;
import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.HttpConnectionFactory;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.handler.AbstractHandler;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
public class NhttpExpectRetryInteropTest {
    private static final String EXPECT      = "100-CoNtInUe";
    private static final String PATH        = "/expectation?variant=a%2Fb";
    private static final String FIRST_417   = "Expectation is unavailable.\n".repeat(1024);
    private static final String SECOND_417  = "Expectation failed again.";
    private static final String STORED      = "Representation stored.";
    private static final byte[] BODY        = { 0, 42, (byte) 0xff, 13, 10, (byte) 0x80 };
    private static final int    WAIT_MILLIS = 6000;

    private enum Entry {
        MODERN,
        LEGACY_SYNC,
        LEGACY_ASYNC
    }

    private static Stream<Arguments> clients() {
        return Stream.of(Entry.values()).flatMap(entry -> Stream.of(Arguments.of(entry, false), Arguments.of(entry, true)));
    }

    @ParameterizedTest(name = "{0}, h2={1}")
    @MethodSource("clients")
    void putRetriesOnceWithTheSameBodyAndWithoutExpect(Entry entry, boolean h2) throws Exception {
        try (Peer peer = new Peer(h2, 200, false)) {
            Request request = request(peer, HttpMethod.PUT, ContentBody.bytes(BODY), true);
            assertResult(entry, h2, request, 200, STORED);
            Observation initial = assertRequest(peer, h2, "PUT", true, BODY);
            Observation repeated = assertRequest(peer, h2, "PUT", false, BODY);
            if (h2) {
                assertEquals(initial.remotePort, repeated.remotePort, "retry must stay on the reusable HTTP/2 connection");
            }
            peer.assertNoMoreRequests(2);
        }
    }

    @ParameterizedTest(name = "{0}, h2={1}")
    @MethodSource("clients")
    void aSecond417IsReturnedAndDoesNotStartAThirdAttempt(Entry entry, boolean h2) throws Exception {
        try (Peer peer = new Peer(h2, 417, false)) {
            Request request = request(peer, HttpMethod.PUT, ContentBody.bytes(BODY), true);
            assertResult(entry, h2, request, 417, SECOND_417);
            assertRequest(peer, h2, "PUT", true, BODY);
            assertRequest(peer, h2, "PUT", false, BODY);
            peer.assertNoMoreRequests(2);
        }
    }

    @ParameterizedTest(name = "{0}, h2={1}")
    @MethodSource("clients")
    void postAndPutWithoutExpectReturnTheFirst417(Entry entry, boolean h2) throws Exception {
        try (Peer peer = new Peer(h2, 200, false)) {
            Request post = request(peer, HttpMethod.POST, ContentBody.bytes(BODY), true);
            assertResult(entry, h2, post, 417, FIRST_417);
            assertRequest(peer, h2, "POST", true, BODY);
            peer.assertNoMoreRequests(1);
        }
        try (Peer peer = new Peer(h2, 200, false)) {
            Request put = request(peer, HttpMethod.PUT, ContentBody.bytes(BODY), false);
            assertResult(entry, h2, put, 417, FIRST_417);
            assertRequest(peer, h2, "PUT", false, BODY);
            peer.assertNoMoreRequests(1);
        }
    }

    @ParameterizedTest(name = "{0}, h2={1}")
    @MethodSource("clients")
    void retryUsesThePreparedBytesOfASingleUseInputStream(Entry entry, boolean h2) throws Exception {
        byte[] bytes = new byte[ContentBody.DEFAULT_STREAM_CHUNK_SIZE * 2 + 29];
        for (int i = 0; i < bytes.length; i++) {
            bytes[i] = (byte) (i * 31);
        }

        SingleUseInput stream = new SingleUseInput(bytes);
        try (Peer peer = new Peer(h2, 200, false)) {
            Request request = request(peer, HttpMethod.PUT, ContentBody.stream(stream, bytes.length), true);
            assertResult(entry, h2, request, 200, STORED);
            assertRequest(peer, h2, "PUT", true, bytes);
            assertRequest(peer, h2, "PUT", false, bytes);
            assertEquals(bytes.length, stream.readBytes.get());
            assertEquals(1, stream.closes.get());
            peer.assertNoMoreRequests(2);
        }
    }

    @ParameterizedTest(name = "h2={0}")
    @ValueSource(booleans = { false, true })
    void theRetryWaitsForTheFull417AndUsesTheOriginalCallDeadline(boolean h2) throws Exception {
        try (Peer peer = new Peer(h2, 200, true); HttpClient client = modernClient(h2, 5000)) {
            Request request = request(peer, HttpMethod.PUT, ContentBody.bytes(BODY), true);
            var result = client.newCall(request).executeAsync();
            try {
                assertTrue(peer.firstResponsePartial.await(2, TimeUnit.SECONDS));
                assertThrows(TimeoutException.class, () -> result.get(2600, TimeUnit.MILLISECONDS));
                assertEquals(1, peer.attempts.get(), "the first 417 body is still incomplete");

                peer.releaseFirstResponse.countDown();
                ExecutionException failure = assertThrows(ExecutionException.class, () -> result.get(3500, TimeUnit.MILLISECONDS));
                IOException cause = assertInstanceOf(IOException.class, failure.getCause());
                assertEquals("call timed out", cause.getMessage());
                assertRequest(peer, h2, "PUT", true, BODY);
                assertRequest(peer, h2, "PUT", false, BODY);
                peer.assertNoMoreRequests(2);
            } finally {
                peer.releaseFirstResponse.countDown();
                peer.releaseLaterResponse.countDown();
            }
        }
    }

    @ParameterizedTest(name = "h2={0}")
    @ValueSource(booleans = { false, true })
    void pendingCallWaitsForBothAttemptsInTheOriginalDispatchSlot(boolean h2) throws Exception {
        try (Peer peer = new Peer(h2, 200, true); HttpClient client = modernClient(h2, WAIT_MILLIS)) {
            var expectedUpload = client.newCall(request(peer, HttpMethod.PUT, ContentBody.bytes(BODY), true)).executeAsync();
            assertTrue(peer.firstResponsePartial.await(2, TimeUnit.SECONDS));
            assertRequest(peer, h2, "PUT", true, BODY);

            byte[] otherBody = { 12, 34 };
            var pending = client.newCall(request(peer, HttpMethod.PUT, ContentBody.bytes(otherBody), false)).executeAsync();
            peer.assertNoMoreRequests(1);
            peer.releaseFirstResponse.countDown();
            assertRequest(peer, h2, "PUT", false, BODY);
            peer.assertNoMoreRequests(2);

            peer.releaseLaterResponse.countDown();
            assertEquals(200, expectedUpload.get(WAIT_MILLIS, TimeUnit.MILLISECONDS).statusCode());
            assertRequest(peer, h2, "PUT", false, otherBody);
            assertEquals(200, pending.get(WAIT_MILLIS, TimeUnit.MILLISECONDS).statusCode());
            peer.assertNoMoreRequests(3);
        }
    }

    @ParameterizedTest(name = "h2={0}")
    @ValueSource(booleans = { false, true })
    void cancelDuringTheFirstResponsePreventsRetryAndReleasesTheSlot(boolean h2) throws Exception {
        try (Peer peer = new Peer(h2, 200, true); HttpClient client = modernClient(h2, WAIT_MILLIS)) {
            var call = client.newCall(request(peer, HttpMethod.PUT, ContentBody.bytes(BODY), true));
            var canceled = call.executeAsync();
            assertTrue(peer.firstResponsePartial.await(2, TimeUnit.SECONDS));
            assertRequest(peer, h2, "PUT", true, BODY);

            byte[] otherBody = { 12, 34 };
            var pending = client.newCall(request(peer, HttpMethod.PUT, ContentBody.bytes(otherBody), false)).executeAsync();
            assertTrue(call.cancel());
            assertTrue(canceled.isCancelled());
            peer.releaseFirstResponse.countDown();
            peer.releaseLaterResponse.countDown();
            assertRequest(peer, h2, "PUT", false, otherBody);
            assertEquals(200, pending.get(WAIT_MILLIS, TimeUnit.MILLISECONDS).statusCode());
            peer.assertNoMoreRequests(2);
        }
    }

    @ParameterizedTest(name = "h2={0}")
    @ValueSource(booleans = { false, true })
    void closingTheClientWhileTheRetryIsPendingCompletesTheOuterCall(boolean h2) throws Exception {
        try (Peer peer = new Peer(h2, 200, true); HttpClient client = modernClient(h2, WAIT_MILLIS)) {
            var result = client.newCall(request(peer, HttpMethod.PUT, ContentBody.bytes(BODY), true)).executeAsync();
            assertTrue(peer.firstResponsePartial.await(2, TimeUnit.SECONDS));
            assertRequest(peer, h2, "PUT", true, BODY);
            peer.releaseFirstResponse.countDown();
            assertRequest(peer, h2, "PUT", false, BODY);

            client.close();
            ExecutionException failure = assertThrows(ExecutionException.class, () -> result.get(WAIT_MILLIS, TimeUnit.MILLISECONDS));
            assertEquals("client is closed", assertInstanceOf(IOException.class, failure.getCause()).getMessage());
            peer.releaseLaterResponse.countDown();
            peer.assertNoMoreRequests(2);
        }
    }

    @ParameterizedTest(name = "h2={0}")
    @ValueSource(booleans = { false, true })
    void legacyCancellationWhileReceivingThe417PreventsRetryAndCallback(boolean h2) throws Exception {
        try (Peer peer = new Peer(h2, 200, true); NetaHttpClient client = legacyClient(h2)) {
            Request request = request(peer, HttpMethod.PUT, ContentBody.bytes(BODY), true);
            AtomicInteger callbacks = new AtomicInteger();
            var result = client.executeAsync(request, new HttpClientCallback() {
                @Override
                public void onSuccess(HttpClientResponse response) {
                    callbacks.incrementAndGet();
                }

                @Override
                public void onFailure(Throwable failure) {
                    callbacks.incrementAndGet();
                }
            });
            assertTrue(peer.firstResponsePartial.await(2, TimeUnit.SECONDS));
            assertRequest(peer, h2, "PUT", true, BODY);
            assertFalse(result.isDone());
            assertTrue(result.cancel());
            peer.releaseFirstResponse.countDown();

            peer.assertNoMoreRequests(1);
            assertTrue(result.isCancelled());
            assertEquals(0, callbacks.get());
        }
    }

    @ParameterizedTest(name = "h2={0}")
    @ValueSource(booleans = { false, true })
    void legacySyncRetryRetainsIndependentResponseTimeouts(boolean h2) throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (Peer peer = new Peer(h2, 200, true); NetaHttpClient client = legacyClient(h2)) {
            Request request = request(peer, HttpMethod.PUT, ContentBody.bytes(BODY), true);
            Future<HttpClientResponse> result = executor.submit(() -> client.execute(request, 4000));
            assertTrue(peer.firstResponsePartial.await(2, TimeUnit.SECONDS));
            assertRequest(peer, h2, "PUT", true, BODY);

            assertThrows(TimeoutException.class, () -> result.get(2300, TimeUnit.MILLISECONDS));
            assertEquals(1, peer.attempts.get());
            peer.releaseFirstResponse.countDown();
            assertRequest(peer, h2, "PUT", false, BODY);

            assertThrows(TimeoutException.class, () -> result.get(2300, TimeUnit.MILLISECONDS));
            peer.releaseLaterResponse.countDown();
            assertEquals(200, result.get(1, TimeUnit.SECONDS).statusCode());
            peer.assertNoMoreRequests(2);
        } finally {
            executor.shutdownNow();
        }
    }

    private static NetaHttpClient legacyClient(boolean h2) {
        var policy = h2 ? net.hasor.neta.http.client.HttpVersionPolicy.HTTP_2 : net.hasor.neta.http.client.HttpVersionPolicy.HTTP_1_1;
        return new NetaHttpClient(new HttpClientConfig().versionPolicy(policy).timeoutMillis(WAIT_MILLIS));
    }

    private static Request request(Peer peer, HttpMethod method, ContentBody body, boolean expect) {
        Request.Builder builder = new Request.Builder().url(peer.url()).method(method, body).header("X-Upload", "original");
        if (expect) {
            builder.header("eXpEcT", EXPECT);
        }
        return builder.build();
    }

    private static HttpClient modernClient(boolean h2, int callTimeout) {
        return HttpClient.newBuilder().versionPolicy(h2 ? HttpVersionPolicy.HTTP_2 : HttpVersionPolicy.HTTP_1_1).callTimeout(callTimeout).readTimeout(WAIT_MILLIS).writeTimeout(WAIT_MILLIS).maxConcurrentCalls(1).maxConcurrentCallsPerHost(1).build();
    }

    private static void assertResult(Entry entry, boolean h2, Request request, int status, String body) throws Exception {
        HttpVersion version = h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1;
        if (entry == Entry.MODERN) {
            try (HttpClient client = modernClient(h2, WAIT_MILLIS)) {
                Response response = client.newCall(request).execute();
                assertEquals(version, response.version());
                assertEquals(status, response.statusCode());
                assertBody(body, response.bodyText());
            }
            return;
        }

        var policy = h2 ? net.hasor.neta.http.client.HttpVersionPolicy.HTTP_2 : net.hasor.neta.http.client.HttpVersionPolicy.HTTP_1_1;
        try (NetaHttpClient client = new NetaHttpClient(new HttpClientConfig().versionPolicy(policy).timeoutMillis(WAIT_MILLIS))) {
            HttpClientResponse response;
            if (entry == Entry.LEGACY_SYNC) {
                response = client.execute(request, WAIT_MILLIS);
            } else {
                AtomicInteger callbacks = new AtomicInteger();
                AtomicReference<HttpClientResponse> reported = new AtomicReference<>();
                response = client.executeAsync(request, new HttpClientCallback() {
                    @Override
                    public void onSuccess(HttpClientResponse completed) {
                        reported.set(completed);
                        callbacks.incrementAndGet();
                    }

                    @Override
                    public void onFailure(Throwable failure) {
                        callbacks.incrementAndGet();
                    }
                }).get(WAIT_MILLIS, TimeUnit.MILLISECONDS);
                assertSame(response, reported.get());
                assertEquals(1, callbacks.get());
            }
            assertEquals(version, response.version());
            assertEquals(status, response.statusCode());
            assertBody(body, response.bodyText());
        }
    }

    private static void assertBody(String expected, String received) {
        assertEquals(expected.length(), received.length(), "response body length");
        assertEquals(expected, received);
    }

    private static Observation assertRequest(Peer peer, boolean h2, String method, boolean expect, byte[] body) throws InterruptedException {
        Observation request = peer.received.poll(WAIT_MILLIS, TimeUnit.MILLISECONDS);
        assertNotNull(request, "peer did not receive a complete request");
        assertEquals(h2 ? "HTTP/2.0" : "HTTP/1.1", request.protocol);
        assertEquals(method, request.method);
        assertEquals(PATH, request.target);
        assertEquals(expect ? EXPECT : null, request.expect);
        assertEquals("original", request.upload);
        assertArrayEquals(body, request.body);
        return request;
    }

    private static final class Observation {
        private final String protocol;
        private final String method;
        private final String target;
        private final String expect;
        private final String upload;
        private final int    remotePort;
        private final byte[] body;

        private Observation(HttpServletRequest request, byte[] body) {
            this.protocol = request.getProtocol();
            this.method = request.getMethod();
            this.target = request.getRequestURI() + "?" + request.getQueryString();
            this.expect = request.getHeader("Expect");
            this.upload = request.getHeader("X-Upload");
            this.remotePort = request.getRemotePort();
            this.body = body;
        }
    }

    private static final class Peer implements AutoCloseable {
        private final Server                     server               = new Server();
        private final ServerConnector            connector;
        private final BlockingQueue<Observation> received             = new LinkedBlockingQueue<>();
        private final AtomicInteger              attempts             = new AtomicInteger();
        private final CountDownLatch             firstResponsePartial = new CountDownLatch(1);
        private final CountDownLatch             releaseFirstResponse;
        private final CountDownLatch             releaseLaterResponse;

        private Peer(boolean h2, int secondStatus, boolean gated) throws Exception {
            this.releaseFirstResponse = new CountDownLatch(gated ? 1 : 0);
            this.releaseLaterResponse = new CountDownLatch(gated ? 1 : 0);
            HttpConfiguration configuration = new HttpConfiguration();
            this.connector = new ServerConnector(this.server, h2 ? new HTTP2CServerConnectionFactory(configuration) : new HttpConnectionFactory(configuration));
            this.connector.setHost("127.0.0.1");
            this.connector.setPort(0);
            this.server.addConnector(this.connector);
            this.server.setHandler(new AbstractHandler() {
                @Override
                public void handle(String target, org.eclipse.jetty.server.Request base, HttpServletRequest request, HttpServletResponse response) throws IOException {
                    int attempt = attempts.incrementAndGet();
                    // Consuming the upload permits Jetty to send any required informational 100 response.
                    byte[] body = request.getInputStream().readAllBytes();
                    received.add(new Observation(request, body));
                    base.setHandled(true);

                    int status = attempt == 1 ? 417 : secondStatus;
                    String text = attempt == 1 ? FIRST_417 : status == 417 ? SECOND_417 : STORED;
                    byte[] bytes = text.getBytes(StandardCharsets.US_ASCII);
                    response.setStatus(status);
                    response.setContentLength(bytes.length);
                    if (gated && attempt == 1) {
                        response.getOutputStream().write(bytes, 0, 4);
                        response.flushBuffer();
                        firstResponsePartial.countDown();
                        await(releaseFirstResponse);
                        response.getOutputStream().write(bytes, 4, bytes.length - 4);
                    } else {
                        await(releaseLaterResponse);
                        response.getOutputStream().write(bytes);
                    }
                }
            });
            this.server.start();
        }

        private void assertNoMoreRequests(int expected) throws InterruptedException {
            assertNull(this.received.poll(200, TimeUnit.MILLISECONDS), "unexpected additional request attempt");
            assertEquals(expected, this.attempts.get());
        }

        private static void await(CountDownLatch gate) throws IOException {
            try {
                if (!gate.await(WAIT_MILLIS, TimeUnit.MILLISECONDS)) {
                    throw new IOException("response gate timed out");
                }
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new IOException(failure);
            }
        }

        private String url() {
            return "http://127.0.0.1:" + this.connector.getLocalPort() + PATH;
        }

        @Override
        public void close() throws Exception {
            this.releaseFirstResponse.countDown();
            this.releaseLaterResponse.countDown();
            this.server.stop();
        }
    }

    private static final class SingleUseInput extends InputStream {
        private final ByteArrayInputStream source;
        private final AtomicInteger        readBytes = new AtomicInteger();
        private final AtomicInteger        closes    = new AtomicInteger();

        private SingleUseInput(byte[] bytes) {
            this.source = new ByteArrayInputStream(bytes);
        }

        @Override
        public int read() throws IOException {
            this.checkOpen();
            int value = this.source.read();
            if (value >= 0) {
                this.readBytes.incrementAndGet();
            }
            return value;
        }

        @Override
        public int read(byte[] buffer, int offset, int length) throws IOException {
            this.checkOpen();
            int count = this.source.read(buffer, offset, length);
            if (count > 0) {
                this.readBytes.addAndGet(count);
            }
            return count;
        }

        private void checkOpen() throws IOException {
            if (this.closes.get() != 0) {
                throw new IOException("the request InputStream was already consumed");
            }
        }

        @Override
        public void close() {
            this.closes.incrementAndGet();
        }
    }
}
