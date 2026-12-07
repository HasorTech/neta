/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.codec.http.HttpContentTooLargeException;
import net.hasor.neta.codec.http.HttpVersion;
import net.hasor.neta.http.client.HttpClientConfig;
import net.hasor.neta.http.client.HttpClientResponse;
import net.hasor.neta.http.client.NetaHttpClient;
import net.hasor.nhttp.client.HttpClient;
import net.hasor.nhttp.client.HttpVersionPolicy;
import net.hasor.nhttp.client.Response;
import net.hasor.nhttp.request.Request;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.HttpHeader;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.http2.ErrorCode;
import org.eclipse.jetty.http2.HTTP2Session;
import org.eclipse.jetty.http2.api.Session;
import org.eclipse.jetty.http2.api.Stream;
import org.eclipse.jetty.http2.api.server.ServerSessionListener;
import org.eclipse.jetty.http2.frames.*;
import org.eclipse.jetty.http2.server.RawHTTP2ServerConnectionFactory;
import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.util.Callback;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(value = 30, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class NhttpHttp2ReuseLifecycleInteropTest {
    @Test
    public void initialZeroCapacityKeepsTheModernConnectionAfterACallTimeout() throws Exception {
        try (Peer peer = new Peer(0); HttpClient client = HttpClient.newBuilder().versionPolicy(HttpVersionPolicy.HTTP_2).connectTimeout(5_000).writeTimeout(10_000).callTimeout(2_000).build()) {
            Future<Response> first = peer.call(client, "/timed-out");
            Session session = peer.initialSettingsExchange();
            ExecutionException failed = assertThrows(ExecutionException.class, () -> first.get(5, TimeUnit.SECONDS));
            assertInstanceOf(IOException.class, failed.getCause());
            assertEquals("call timed out", failed.getCause().getMessage());

            Future<Response> next = peer.call(client, "/resumed");
            Observed resumed = peer.reopenInitialCapacity(session);
            resumed.respond("resumed");
            assertResponse(next, "resumed");
            peer.assertHealthy();
        }
    }

    @Test
    public void initialZeroCapacityKeepsTheLegacyConnectionAfterAWriteTimeout() throws Exception {
        HttpClientConfig config = new HttpClientConfig().versionPolicy(net.hasor.neta.http.client.HttpVersionPolicy.HTTP_2);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        try (Peer peer = new Peer(0); NetaHttpClient client = new NetaHttpClient(config)) {
            java.util.concurrent.Future<HttpClientResponse> first = caller.submit(() -> client.execute(peer.get("/timed-out"), 2_000));
            Session session = peer.initialSettingsExchange();
            ExecutionException failed = assertThrows(ExecutionException.class, () -> first.get(5, TimeUnit.SECONDS));
            IOException failure = assertInstanceOf(IOException.class, failed.getCause());
            assertInstanceOf(TimeoutException.class, failure.getCause());

            java.util.concurrent.Future<HttpClientResponse> next = caller.submit(() -> client.execute(peer.get("/resumed"), 5_000));
            Observed resumed = peer.reopenInitialCapacity(session);
            resumed.respond("resumed");
            HttpClientResponse response = next.get(5, TimeUnit.SECONDS);
            assertEquals(HttpVersion.HTTP_2_0, response.version());
            assertEquals(200, response.statusCode());
            assertEquals("resumed", response.bodyText());
            peer.assertHealthy();
        } finally {
            caller.shutdownNow();
        }
    }

    @Test
    public void peerLimitsOneAndZeroQueueCallsAndResumeOnTheSameConnection() throws Exception {
        try (Peer peer = new Peer(1); HttpClient client = client()) {
            Future<Response> active = peer.call(client, "/active");
            Observed first = peer.request("/active");
            Session session = first.session();
            peer.barrier(session);

            Future<Response> waiting = peer.call(client, "/waiting");
            peer.assertNoRequest("SETTINGS=1 must leave the second call queued while the first holds its slot");

            peer.limit(session, 0);
            assertFalse(active.isDone(), "SETTINGS=0 discarded an existing stream");
            first.respond("active");
            assertResponse(active, "active");
            peer.assertNoRequest("SETTINGS=0 must hold the waiting call after the active stream ends");
            assertFalse(waiting.isDone(), "the waiting call failed instead of queuing");
            assertEquals(1, peer.accepted.get(), "the client opened a second connection to avoid the peer limit");

            peer.limit(session, 1);
            Observed second = peer.request("/waiting");
            assertSame(session, second.session());
            assertTrue(second.id() > first.id());
            second.respond("waiting");
            assertResponse(waiting, "waiting");
            assertEquals(1, peer.accepted.get());
            peer.assertHealthy();
        }
    }

    @Test
    public void cancellingOneOpenStreamSendsCancelAndPreservesSiblingAndReuse() throws Exception {
        try (Peer peer = new Peer(4); HttpClient client = client()) {
            Future<Response> cancelled = peer.call(client, "/cancel");
            Observed doomed = peer.request("/cancel");
            Future<Response> kept = peer.call(client, "/sibling");
            Observed sibling = peer.request("/sibling");
            assertSame(doomed.session(), sibling.session(), "the two calls must overlap on the same connection");
            assertFalse(kept.isDone());

            assertTrue(cancelled.cancel());
            StreamReset reset = peer.resets.poll(5, TimeUnit.SECONDS);
            assertNotNull(reset, "Jetty did not receive a stream reset for the cancelled call");
            assertSame(doomed.session(), reset.session);
            assertEquals(doomed.id(), reset.frame.getStreamId());
            assertEquals(ErrorCode.CANCEL_STREAM_ERROR.code, reset.frame.getError());
            assertTrue(cancelled.isCancelled());
            assertFalse(kept.isDone(), "cancellation completed the sibling future");

            sibling.respond("sibling");
            assertResponse(kept, "sibling");
            Future<Response> following = peer.call(client, "/following");
            Observed next = peer.request("/following");
            assertSame(sibling.session(), next.session());
            assertTrue(next.id() > sibling.id());
            next.respond("following");
            assertResponse(following, "following");

            peer.barrier(next.session());
            assertTrue(peer.resets.isEmpty(), "cancel sent an extra reset " + peer.resets);
            assertEquals(1, peer.accepted.get());
            peer.assertHealthy();
        }
    }

    @Test
    public void goawayDrainsAcceptedCallAndNewCallsShareOneReplacement() throws Exception {
        try (Peer peer = new Peer(4); HttpClient client = client()) {
            Future<Response> draining = peer.call(client, "/draining");
            Observed old = peer.request("/draining");
            peer.goAway(old);

            Future<Response> left = peer.call(client, "/left");
            Future<Response> right = peer.call(client, "/right");
            Observed a = peer.nextRequest();
            Observed b = peer.nextRequest();
            assertEquals(Set.of("/left", "/right"), Set.of(a.path, b.path));
            assertNotSame(old.session(), a.session(), "a new call used the draining connection");
            assertSame(a.session(), b.session(), "overlapping calls opened multiple replacement connections");
            assertNotEquals(a.id(), b.id());
            assertEquals(2, peer.accepted.get(), "expected the draining connection and one replacement");
            assertFalse(draining.isDone(), "GOAWAY ended an accepted call");
            assertFalse(left.isDone());
            assertFalse(right.isDone());

            old.respond("old");
            assertResponse(draining, "old");
            b.respond(b.path);
            a.respond(a.path);
            assertResponse(left, "/left");
            assertResponse(right, "/right");

            Future<Response> following = peer.call(client, "/following");
            Observed next = peer.request("/following");
            assertSame(a.session(), next.session(), "replacement connection was not reused");
            assertTrue(next.id() > Math.max(a.id(), b.id()));
            next.respond("following");
            assertResponse(following, "following");
            assertEquals(2, peer.accepted.get());
            peer.assertHealthy();
        }
    }

    @Test
    public void responseReadDeadlineStartsAfterTheQueuedRequestIsSent() throws Exception {
        try (Peer peer = new Peer(1); HttpClient client = client(1_048_576, 1_000)) {
            Future<Response> priming = peer.call(client, "/priming");
            Observed warm = peer.request("/priming");
            Session session = warm.session();
            peer.limit(session, 0);
            warm.respond("priming");
            assertResponse(priming, "priming");

            Future<Response> waiting = peer.call(client, "/waiting");
            assertThrows(TimeoutException.class, () -> waiting.get(2_300, TimeUnit.MILLISECONDS));
            assertFalse(waiting.isDone(), "the response read deadline ran before the request could be sent");
            peer.assertNoRequest("the peer still has a zero-stream limit");
            assertEquals(1, peer.accepted.get());

            peer.limit(session, 1);
            Observed resumed = peer.request("/waiting");
            assertSame(session, resumed.session());
            resumed.respond("resumed");
            assertResponse(waiting, "resumed");
            peer.assertHealthy();
        }
    }

    @Test
    public void peerOutputShutdownKeepsCompletedResponseAndReplacesConnection() throws Exception {
        try (Peer peer = new Peer(4); HttpClient client = client()) {
            Future<Response> completed = peer.call(client, "/completed");
            Observed finished = peer.request("/completed");
            Future<Response> interrupted = peer.call(client, "/interrupted");
            Observed pending = peer.request("/interrupted");
            assertSame(finished.session(), pending.session());

            finished.respond("completed");
            assertFalse(interrupted.isDone());
            ((HTTP2Session) finished.session()).getEndPoint().shutdownOutput();
            assertResponse(completed, "completed");
            ExecutionException failed = assertThrows(ExecutionException.class, () -> interrupted.get(5, TimeUnit.SECONDS));
            assertInstanceOf(IOException.class, failed.getCause());

            Future<Response> after = peer.call(client, "/after-fin");
            Observed replacement = peer.request("/after-fin");
            assertNotSame(finished.session(), replacement.session());
            replacement.respond("replacement");
            assertResponse(after, "replacement");

            Future<Response> following = peer.call(client, "/following");
            Observed next = peer.request("/following");
            assertSame(replacement.session(), next.session());
            next.respond("following");
            assertResponse(following, "following");
            assertEquals(2, peer.accepted.get());
            peer.assertHealthy();
        }
    }

    @ParameterizedTest(name = "declared length={0}")
    @ValueSource(booleans = { true, false })
    public void oversizedResponseFailsOnlyItsOwnStream(boolean declaredLength) throws Exception {
        int limit = 16;
        String chunk = "abcdefghijkl";
        long totalSize = 2L * chunk.length();
        try (Peer peer = new Peer(4); HttpClient client = client(limit)) {
            Future<Response> oversized = peer.call(client, "/oversized");
            Observed limited = peer.request("/oversized");
            Future<Response> ordinary = peer.call(client, "/ordinary");
            Observed sibling = peer.request("/ordinary");
            assertSame(limited.session(), sibling.session(), "the responses must overlap on the same physical connection");

            limited.headers(declaredLength ? totalSize : -1L);
            if (!declaredLength) {
                limited.data(chunk, false);
                peer.barrier(limited.session());
                assertFalse(oversized.isDone(), "one DATA frame within the limit must remain in progress");
                limited.data(chunk, false);
            }
            // Keep the response open so the peer can observe a reset as soon as the limit is crossed.
            ExecutionException failed = assertThrows(ExecutionException.class, () -> oversized.get(5, TimeUnit.SECONDS));
            HttpContentTooLargeException length = contentLimit(failed);
            assertEquals(limit, length.limit());
            assertEquals(totalSize, length.actual());
            StreamReset reset = peer.resets.poll(5, TimeUnit.SECONDS);
            assertNotNull(reset, "the peer did not receive a reset for the oversized stream");
            assertSame(limited.session(), reset.session);
            assertEquals(limited.id(), reset.frame.getStreamId());
            assertFalse(ordinary.isDone(), "the response limit completed the sibling future");

            sibling.respond("ordinary");
            assertResponse(ordinary, "ordinary");
            Future<Response> following = peer.call(client, "/following");
            Observed next = peer.request("/following");
            assertSame(limited.session(), next.session(), "response size failure replaced a healthy HTTP/2 connection");
            assertTrue(next.id() > sibling.id());
            next.respond("following");
            assertResponse(following, "following");

            peer.barrier(next.session());
            assertTrue(peer.resets.isEmpty(), "response size failure reset another stream " + peer.resets);
            assertEquals(1, peer.accepted.get());
            peer.assertHealthy();
        }
    }

    private static HttpContentTooLargeException contentLimit(ExecutionException failure) {
        Throwable cause = failure.getCause();
        while (cause != null) {
            if (cause instanceof HttpContentTooLargeException limit) {
                return limit;
            }
            cause = cause.getCause();
        }
        return fail("expected a response body size exception", failure);
    }

    private static HttpClient client() {
        return client(1_048_576);
    }

    private static HttpClient client(int limit) {
        return client(limit, 10_000);
    }

    private static HttpClient client(int limit, int readTimeout) {
        return HttpClient.newBuilder().versionPolicy(HttpVersionPolicy.HTTP_2).connectTimeout(5_000).readTimeout(readTimeout).writeTimeout(10_000).callTimeout(15_000).maxConcurrentCallsPerHost(8).maxContentLength(limit).build();
    }

    private static void assertResponse(Future<Response> future, String body) throws Exception {
        Response result = future.get(5, TimeUnit.SECONDS);
        assertEquals(HttpVersion.HTTP_2_0, result.version());
        assertEquals(200, result.statusCode());
        assertEquals(body, result.bodyText());
    }

    private static final class Peer implements AutoCloseable {
        private final Server                           server   = new Server();
        private final BlockingQueue<Observed>          opened   = new LinkedBlockingQueue<>();
        private final BlockingQueue<StreamReset>       resets   = new LinkedBlockingQueue<>();
        private final BlockingQueue<PingFrame>         replies  = new LinkedBlockingQueue<>();
        private final BlockingQueue<Session>           settings = new LinkedBlockingQueue<>();
        private final ConcurrentLinkedQueue<Throwable> errors   = new ConcurrentLinkedQueue<>();
        private final AtomicInteger                    accepted = new AtomicInteger();
        private final ServerConnector                  connector;
        private       long                             ping;

        private Peer(int limit) throws Exception {
            RawHTTP2ServerConnectionFactory h2 = new RawHTTP2ServerConnectionFactory(new HttpConfiguration(), new ServerSessionListener.Adapter() {
                @Override
                public void onAccept(Session session) {
                    accepted.incrementAndGet();
                }

                @Override
                public Map<Integer, Integer> onPreface(Session session) {
                    return Map.of(SettingsFrame.MAX_CONCURRENT_STREAMS, limit);
                }

                @Override
                public void onSettings(Session session, SettingsFrame frame) {
                    if (!frame.isReply()) {
                        settings.add(session);
                    }
                }

                @Override
                public void onPing(Session session, PingFrame frame) {
                    if (frame.isReply()) {
                        replies.add(frame);
                    }
                }

                @Override
                public Stream.Listener onNewStream(Stream stream, HeadersFrame frame) {
                    MetaData.Request request = (MetaData.Request) frame.getMetaData();
                    opened.add(new Observed(stream, request.getURI().getPath()));

                    return new Stream.Listener.Adapter() {
                        @Override
                        public void onReset(Stream resetStream, ResetFrame frame) {
                            resets.add(new StreamReset(resetStream.getSession(), frame));
                        }
                    };
                }

                @Override
                public void onFailure(Session session, Throwable failure) {
                    errors.add(failure);
                }
            });
            // Leave an observer slot so an early HEADERS at initial zero is visible to onNewStream.
            h2.setMaxConcurrentStreams(Math.max(1, limit));
            this.connector = new ServerConnector(this.server, h2);
            this.connector.setHost("127.0.0.1");
            this.connector.setPort(0);
            this.server.addConnector(this.connector);
            this.server.start();
        }

        private Future<Response> call(HttpClient client, String path) {
            return client.newCall(this.get(path)).executeAsync();
        }

        private Request get(String path) {
            String url = "http://127.0.0.1:" + this.connector.getLocalPort() + path;
            return new Request.Builder().url(url).get().build();
        }

        private Session initialSettingsExchange() throws Exception {
            // Jetty has already queued its initial SETTINGS when it consumes the client's SETTINGS.
            Session session = this.settings.poll(5, TimeUnit.SECONDS);
            assertNotNull(session, "the connection must complete the initial SETTINGS exchange");
            this.barrier(session);
            return session;
        }

        private Observed reopenInitialCapacity(Session session) throws Exception {
            this.barrier(session);
            this.assertNoRequest("SETTINGS=0 must keep both calls off the wire");
            assertTrue(this.resets.isEmpty(), "an unsent call must not send a reset");
            assertEquals(1, this.accepted.get(), "an initial zero limit must not trigger a new connection");

            this.limit(session, 1);
            Observed resumed = this.request("/resumed");
            assertSame(session, resumed.session(), "the call should reuse the original physical connection");
            assertEquals(1, this.accepted.get());
            return resumed;
        }

        private Observed request(String path) throws InterruptedException {
            Observed request = this.nextRequest();
            assertEquals(path, request.path);
            return request;
        }

        private Observed nextRequest() throws InterruptedException {
            Observed request = this.opened.poll(5, TimeUnit.SECONDS);
            assertNotNull(request, "Jetty did not receive request " + this.errors);
            return request;
        }

        private void assertNoRequest(String message) throws InterruptedException {
            Observed request = this.opened.poll(300, TimeUnit.MILLISECONDS);
            assertNull(request, () -> message + " (received " + request.path + ")");
        }

        private void limit(Session session, int limit) throws Exception {
            CompletableFuture<Void> sent = new CompletableFuture<>();
            session.settings(new SettingsFrame(Map.of(SettingsFrame.MAX_CONCURRENT_STREAMS, limit), false), callback(sent));
            sent.get(5, TimeUnit.SECONDS);
            // The next frame is sent on the same connection after SETTINGS.
            this.barrier(session);
        }

        private void goAway(Observed lastAccepted) throws Exception {
            CompletableFuture<Void> sent = new CompletableFuture<>();
            HTTP2Session session = (HTTP2Session) lastAccepted.session();
            assertTrue(session.goAway(new GoAwayFrame(lastAccepted.id(), ErrorCode.NO_ERROR.code, new byte[0]), callback(sent)));
            sent.get(5, TimeUnit.SECONDS);
            // The accepted stream keeps the connection open while the client receives GOAWAY.
            this.barrier(session);
        }

        private void barrier(Session session) throws Exception {
            long token = ++this.ping;
            CompletableFuture<Void> sent = new CompletableFuture<>();
            session.ping(new PingFrame(ByteBuffer.allocate(8).putLong(token).array(), false), callback(sent));
            sent.get(5, TimeUnit.SECONDS);
            PingFrame reply = this.replies.poll(5, TimeUnit.SECONDS);
            assertNotNull(reply, "Jetty did not receive PING ACK " + this.errors);
            assertEquals(token, ByteBuffer.wrap(reply.getPayload()).getLong());
        }

        private void assertHealthy() {
            assertTrue(this.errors.isEmpty(), this.errors.toString());
        }

        @Override
        public void close() throws Exception {
            this.server.stop();
        }
    }

    private static final class Observed {
        private final Stream stream;
        private final String path;

        private Observed(Stream stream, String path) {
            this.stream = stream;
            this.path = path;
        }

        private Session session() {
            return this.stream.getSession();
        }

        private int id() {
            return this.stream.getId();
        }

        private void respond(String value) throws Exception {
            byte[] body = value.getBytes(StandardCharsets.US_ASCII);
            this.headers(body.length);
            this.data(body, true);
        }

        private void headers(long length) throws Exception {
            HttpFields fields = new HttpFields();
            if (length >= 0) {
                fields.put(HttpHeader.CONTENT_LENGTH, Long.toString(length));
            }
            MetaData.Response status = new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, fields);
            CompletableFuture<Void> headers = new CompletableFuture<>();
            this.stream.headers(new HeadersFrame(this.id(), status, null, false), callback(headers));
            headers.get(5, TimeUnit.SECONDS);
        }

        private void data(String value, boolean end) throws Exception {
            this.data(value.getBytes(StandardCharsets.US_ASCII), end);
        }

        private void data(byte[] body, boolean end) throws Exception {
            CompletableFuture<Void> data = new CompletableFuture<>();
            this.stream.data(new DataFrame(this.id(), ByteBuffer.wrap(body), end), callback(data));
            data.get(5, TimeUnit.SECONDS);
        }

        public Stream getStream() {
            return this.stream;
        }

        public String getPath() {
            return this.path;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof Observed other
                && java.util.Objects.equals(this.stream, other.stream)
                && java.util.Objects.equals(this.path, other.path);
        }

        @Override
        public int hashCode() {
            int hash = java.util.Objects.hashCode(this.stream);
            hash = 31 * hash + java.util.Objects.hashCode(this.path);
            return hash;
        }

        @Override
        public String toString() {
            return "Observed[stream=" + this.stream + ", path=" + this.path + "]";
        }
    }

    private static final class StreamReset {
        private final Session session;
        private final ResetFrame frame;

        private StreamReset(Session session, ResetFrame frame) {
            this.session = session;
            this.frame = frame;
        }

        public Session getSession() {
            return this.session;
        }

        public ResetFrame getFrame() {
            return this.frame;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof StreamReset other
                && java.util.Objects.equals(this.session, other.session)
                && java.util.Objects.equals(this.frame, other.frame);
        }

        @Override
        public int hashCode() {
            int hash = java.util.Objects.hashCode(this.session);
            hash = 31 * hash + java.util.Objects.hashCode(this.frame);
            return hash;
        }

        @Override
        public String toString() {
            return "StreamReset[session=" + this.session + ", frame=" + this.frame + "]";
        }
    }

    private static Callback callback(CompletableFuture<Void> future) {
        return Callback.from(() -> future.complete(null), future::completeExceptionally);
    }
}
