/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.neta.codec.http.headers.HttpDate;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.*;
import okhttp3.ConnectionSpec;
import okhttp3.OkHttpClient;
import okhttp3.Protocol;
import okhttp3.RequestBody;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.api.Connection;
import org.eclipse.jetty.client.api.ContentResponse;
import org.eclipse.jetty.client.api.Request;
import org.eclipse.jetty.client.util.BytesContentProvider;
import org.eclipse.jetty.client.util.FutureResponseListener;
import org.eclipse.jetty.http.HttpVersion;
import org.eclipse.jetty.util.Promise;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.CsvSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "transport={0},version={1}", quoteTextArguments = false)
@CsvSource({ "TCP,1.0", "TCP,1.1", "TCP,2", "TLSv1.2,1.0", "TLSv1.2,1.1", "TLSv1.2,2", "TLSv1.3,1.0", "TLSv1.3,1.1", "TLSv1.3,2" })
@Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class ServletResourceStatusInteropTest {
    private static final String            DOCUMENT        = "/document";
    private static final String            JOBS            = "/jobs";
    private static final String            PROXY_DOCUMENT  = "/proxy/document";
    private static final String            TEXT_UTF8       = "text/plain; charset=UTF-8";
    private static final String            EMPTY_TAG       = "\"\"";
    private static final String            REPLACEMENT_TAG = "\"revision-2\"";
    private static final String            WEAK_TAG        = "W/\"revision-3\"";
    private static       ServletInteropTls tls;

    private final String transport;
    private final String version;

    public ServletResourceStatusInteropTest(String transport, String version) {
        this.transport = transport;
        this.version = version;
    }

    @BeforeAll
    public static void trust() throws Exception {
        tls = ServletInteropTls.create();
    }

    @Test
    public void putCreatesThenReplacesTheTargetRepresentation() throws Exception {
        try (Peer peer = new Peer()) {
            String initial = "first café";
            Reply created = peer.exchange(DOCUMENT, "PUT", initial, Map.of());
            assertEquals(201, created.status);
            assertNull(created.field(HttpHeaderNames.LOCATION));
            assertEquals(initial, created.body);
            assertEquals(EMPTY_TAG, created.field(HttpHeaderNames.ETAG));

            Reply fromTarget = peer.exchange(DOCUMENT, "GET", null, Map.of());
            assertEquals(200, fromTarget.status);
            assertEquals(initial, fromTarget.body);
            assertEquals(EMPTY_TAG, fromTarget.field(HttpHeaderNames.ETAG));
            assertNotModified(peer, EMPTY_TAG, fromTarget);

            String replacement = "second café";
            Reply replaced = peer.exchange(DOCUMENT, "PUT", replacement, Map.of());
            assertEquals(204, replaced.status);
            assertEquals("", replaced.body);
            assertNull(replaced.field(HttpHeaderNames.CONTENT_LENGTH));
            assertNull(replaced.field(HttpHeaderNames.TRANSFER_ENCODING));
            assertEquals(REPLACEMENT_TAG, replaced.field(HttpHeaderNames.ETAG));

            Reply afterReplacement = peer.exchange(DOCUMENT, "GET", null, Map.of(HttpHeaderNames.IF_NONE_MATCH, EMPTY_TAG));
            assertEquals(200, afterReplacement.status);
            assertEquals(replacement, afterReplacement.body);
            assertEquals(REPLACEMENT_TAG, afterReplacement.field(HttpHeaderNames.ETAG));

            Reply transformed = peer.exchange(DOCUMENT, "PUT", "  third café  ", Map.of("X-Transform", "trim"));
            assertEquals(200, transformed.status);
            assertNull(transformed.field(HttpHeaderNames.ETAG));
            assertNull(transformed.field(HttpHeaderNames.LAST_MODIFIED));
            assertEquals("third café", transformed.body);
            assertEquals(peer.uri(DOCUMENT), peer.uri(DOCUMENT).resolve(transformed.field(HttpHeaderNames.CONTENT_LOCATION)));

            Reply afterTransform = peer.exchange(DOCUMENT, "GET", null, Map.of());
            assertEquals(200, afterTransform.status);
            assertEquals(transformed.body, afterTransform.body);
            assertEquals(WEAK_TAG, afterTransform.field(HttpHeaderNames.ETAG));
            assertNotModified(peer, "\"revision-3\"", afterTransform);
        }
    }

    @Test
    public void deleteReportsPendingOrCompletedRemovalAndPreservesResponseFraming() throws Exception {
        AtomicReference<String> document = new AtomicReference<>("first");
        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPut(ServletRequest request, ServletResponse response) throws IOException {
                document.set(request.getBodyAsString("UTF-8"));
                response.setStatus(201);
            }

            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                String current = document.get();
                if (current == null) {
                    response.setStatus(404);
                } else {
                    response.write(current);
                }
            }

            @Override
            protected void doDelete(ServletRequest request, ServletResponse response) throws IOException {
                if (StringUtils.equals("respond-async", request.getHeader("Prefer"))) {
                    response.setStatus(202);
                    response.write("pending " + PROXY_DOCUMENT);
                    return;
                }

                String removed = document.getAndSet(null);
                if (StringUtils.equals("return=representation", request.getHeader("Prefer"))) {
                    response.setStatus(200);
                    response.write("removed " + removed);
                } else {
                    response.setStatus(204);
                }
            }
        })) {
            Reply deferred = peer.exchange(PROXY_DOCUMENT, "DELETE", null, Map.of("Prefer", "respond-async"));
            assertEquals(202, deferred.status);
            assertEquals("pending " + PROXY_DOCUMENT, deferred.body);
            assertEquals("first", peer.exchange(PROXY_DOCUMENT, "GET", null, Map.of()).body);

            Reply completed = peer.exchange(PROXY_DOCUMENT, "DELETE", null, Map.of());
            assertEquals(204, completed.status);
            assertEquals("", completed.body);
            assertNull(completed.field(HttpHeaderNames.CONTENT_LENGTH));
            assertNull(completed.field(HttpHeaderNames.TRANSFER_ENCODING));
            assertEquals(404, peer.exchange(PROXY_DOCUMENT, "GET", null, Map.of()).status);

            assertEquals(201, peer.exchange(PROXY_DOCUMENT, "PUT", "second", Map.of()).status);
            Reply explained = peer.exchange(PROXY_DOCUMENT, "DELETE", null, Map.of("Prefer", "return=representation"));
            assertEquals(200, explained.status);
            assertEquals("removed second", explained.body);
            assertEquals(404, peer.exchange(PROXY_DOCUMENT, "GET", null, Map.of()).status);
        }
    }

    @Test
    public void postCanReferTheClientToAnExistingRepresentationWithSeeOther() throws Exception {
        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                assertEquals("existing", request.getBodyAsString("UTF-8"));
                response.setStatus(303);
                response.setHeader(HttpHeaderNames.LOCATION, "/document");
            }
        })) {
            assertEquals(201, peer.exchange(DOCUMENT, "PUT", "existing", Map.of()).status);
            Reply seeOther = peer.exchange(PROXY_DOCUMENT, "POST", "existing", Map.of());
            assertEquals(303, seeOther.status);
            assertEquals(DOCUMENT, seeOther.field(HttpHeaderNames.LOCATION));
            Reply representation = peer.exchange(peer.uri(PROXY_DOCUMENT).resolve(seeOther.field(HttpHeaderNames.LOCATION)).getRawPath(), "GET", null, Map.of());
            assertEquals(200, representation.status);
            assertEquals("existing", representation.body);
        }
    }

    private static void assertNotModified(Peer peer, String condition, Reply representation) throws Exception {
        for (String method : List.of("GET", "HEAD")) {
            Reply reply = peer.exchange(DOCUMENT, method, null, Map.of(HttpHeaderNames.IF_NONE_MATCH, condition));
            assertEquals(304, reply.status);
            assertEquals("", reply.body);
            assertNull(reply.field(HttpHeaderNames.TRANSFER_ENCODING));
            for (String field : List.of(HttpHeaderNames.ETAG, HttpHeaderNames.CONTENT_LOCATION, HttpHeaderNames.VARY, HttpHeaderNames.CACHE_CONTROL, HttpHeaderNames.EXPIRES)) {
                String original = representation.field(field);
                assertNotNull(original, field);
                assertEquals(original, reply.field(field), field);
            }

            String date = reply.field(HttpHeaderNames.DATE);
            HttpDate parsed = HttpDate.parse(date);
            assertNotNull(parsed, date);
            assertEquals(date, parsed.formatImfFixdate());
        }
    }

    @Test
    public void originSendsCanonicalExpiresAndPreservesTheLegacyExpiredMeaning() throws Exception {
        String canonical = "Sun, 06 Nov 1994 08:49:37 GMT";
        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) {
                switch (request.getHeader("X-Expiry")) {
                    case "legacy" -> response.addHeader("eXpIrEs", "Sun Nov  6 08:49:37 1994");
                    case "expired" -> response.setHeader("eXpIrEs", " 0 ");
                    case "bad" -> {
                        response.setHeader(HttpHeaderNames.EXPIRES, canonical);
                        assertThrows(IllegalArgumentException.class, () -> response.setHeader("Expires", "tomorrow"));
                        assertThrows(IllegalArgumentException.class, () -> response.addHeader("Expires", "1"));
                        assertEquals(List.of(canonical), List.copyOf(response.getHeaders(HttpHeaderNames.EXPIRES)));
                    }
                    default -> throw new AssertionError("unexpected expiry test value");
                }
            }
        })) {
            Reply legacy = peer.exchange(PROXY_DOCUMENT, "GET", null, Map.of("X-Expiry", "legacy"));
            assertEquals(200, legacy.status);
            assertEquals(canonical, legacy.field(HttpHeaderNames.EXPIRES));
            Reply expired = peer.exchange(PROXY_DOCUMENT, "GET", null, Map.of("X-Expiry", "expired"));
            assertEquals(200, expired.status);
            assertEquals("Thu, 01 Jan 1970 00:00:00 GMT", expired.field(HttpHeaderNames.EXPIRES));
            Reply invalid = peer.exchange(PROXY_DOCUMENT, "GET", null, Map.of("X-Expiry", "bad"));
            assertEquals(200, invalid.status);
            assertEquals(canonical, invalid.field(HttpHeaderNames.EXPIRES));
        }
    }

    @Test
    public void postIdentifiesTheCreatedRepresentationAndThePendingJobMonitor() throws Exception {
        try (Peer peer = new Peer()) {
            Reply created = peer.exchange(JOBS, "POST", "report", Map.of());
            assertEquals(201, created.status);
            String location = created.field(HttpHeaderNames.LOCATION);
            assertEquals("/jobs/1", location);
            assertEquals(location, created.field(HttpHeaderNames.CONTENT_LOCATION));
            Reply current = peer.exchange(peer.uri(JOBS).resolve(location).getRawPath(), "GET", null, Map.of());
            assertEquals(200, current.status);
            assertEquals("completed report", created.body);
            assertEquals(created.body, current.body);

            Reply accepted = peer.exchange(JOBS, "POST", "export", Map.of("X-Queue", "defer"));
            assertEquals(202, accepted.status);
            assertEquals("pending /jobs/2", accepted.body);
            String monitor = StringUtils.substringAfter(accepted.body, "pending ");
            Reply status = peer.exchange(peer.uri(JOBS).resolve(monitor).getRawPath(), "GET", null, Map.of());
            assertEquals(200, status.status);
            assertEquals("pending export", status.body);
        }
    }

    @Test
    public void transformingIntermediaryReturns203WithTheTransformedRepresentation() throws Exception {
        try (Peer origin = new Peer(); Peer proxy = new Peer(new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                String via = StringUtils.removeStart(request.getProtocol(), "HTTP/") + " test-proxy";
                Reply upstream;
                try {
                    upstream = origin.exchange(DOCUMENT, "GET", null, Map.of(HttpHeaderNames.VIA, via));
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted waiting for the origin", interrupted);
                } catch (Exception failure) {
                    throw new IOException("Could not read from the origin", failure);
                }

                assertEquals(200, upstream.status);
                response.setStatus(203);
                response.setHeader(HttpHeaderNames.VIA, via);
                response.setContentType(TEXT_UTF8);
                response.write("Transformed: " + upstream.body);
            }
        })) {
            String original = "origin café";
            assertEquals(201, origin.exchange(DOCUMENT, "PUT", original, Map.of()).status);

            Reply transformed = proxy.exchange(PROXY_DOCUMENT, "GET", null, Map.of());
            assertEquals(203, transformed.status);
            assertEquals("Transformed: " + original, transformed.body);
            assertTrue(StringUtils.endsWith(transformed.field(HttpHeaderNames.VIA), " test-proxy"));
            assertNull(transformed.field(HttpHeaderNames.ETAG));

            Reply saved = origin.exchange(DOCUMENT, "GET", null, Map.of());
            assertEquals(original, saved.body);
            assertEquals(EMPTY_TAG, saved.field(HttpHeaderNames.ETAG));
        }
    }

    private static final class DocumentServlet extends HttpServlet {
        private String representation;
        private String tag;
        private int    revision;

        @Override
        protected synchronized void doPut(ServletRequest request, ServletResponse response) throws IOException {
            boolean creating = this.representation == null;
            boolean transforming = StringUtils.equals(request.getHeader("X-Transform"), "trim");
            String received = request.getBodyAsString("UTF-8");
            this.representation = transforming ? StringUtils.strip(received) : received;
            this.revision++;
            String revisionTag = "\"revision-" + this.revision + "\"";
            this.tag = transforming ? "W/" + revisionTag : creating ? EMPTY_TAG : revisionTag;

            if (!transforming) {
                response.setHeader(HttpHeaderNames.ETAG, this.tag);
            }
            if (creating || transforming) {
                response.setStatus(creating ? 201 : 200);
                if (transforming) {
                    response.setHeader(HttpHeaderNames.CONTENT_LOCATION, DOCUMENT);
                }
                response.setContentType(TEXT_UTF8);
                response.write(this.representation);
            } else {
                response.setStatus(204);
            }
        }

        @Override
        protected synchronized void doGet(ServletRequest request, ServletResponse response) throws IOException {
            if (this.representation == null) {
                response.setStatus(404);
                return;
            }

            response.setHeader(HttpHeaderNames.ETAG, this.tag);
            response.setHeader(HttpHeaderNames.CONTENT_LOCATION, DOCUMENT);
            response.setHeader(HttpHeaderNames.VARY, "Accept-Language");
            response.setHeader(HttpHeaderNames.CACHE_CONTROL, "max-age=60");
            response.setHeader(HttpHeaderNames.EXPIRES, "Wed, 01 Jan 2031 00:00:00 GMT");
            String condition = request.getHeader(HttpHeaderNames.IF_NONE_MATCH);
            if (StringUtils.equals(StringUtils.removeStart(condition, "W/"), StringUtils.removeStart(this.tag, "W/"))) {
                response.setStatus(304);
                return;
            }

            response.setContentType(TEXT_UTF8);
            response.write(this.representation);
        }
    }

    private static final class JobsServlet extends HttpServlet {
        private final AtomicInteger       ids             = new AtomicInteger();
        private final Map<String, String> representations = new ConcurrentHashMap<>();

        @Override
        protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
            String location = JOBS + "/" + this.ids.incrementAndGet();
            boolean deferred = StringUtils.equals(request.getHeader("X-Queue"), "defer");
            String description = (deferred ? "pending " : "completed ") + request.getBodyAsString("UTF-8");
            this.representations.put(location, description);
            response.setContentType(TEXT_UTF8);
            if (deferred) {
                response.setStatus(202);
                response.write("pending " + location);
            } else {
                response.setStatus(201);
                response.setHeader(HttpHeaderNames.LOCATION, location);
                response.setHeader(HttpHeaderNames.CONTENT_LOCATION, location);
                response.write(description);
            }
        }

        @Override
        protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
            String description = this.representations.get(request.getRequestPath());
            if (description == null) {
                response.setStatus(404);
                return;
            }

            response.setContentType(TEXT_UTF8);
            response.write(description);
        }
    }

    private final class Peer implements AutoCloseable {
        private final NetaHttpServer server       = new NetaHttpServer().http2(true);
        private final boolean        secure       = !StringUtils.equals(transport, "TCP");
        private final boolean        http2        = StringUtils.equals(version, "2");
        private final HttpVersion    http1Version = StringUtils.equals(version, "1.0") ? HttpVersion.HTTP_1_0 : HttpVersion.HTTP_1_1;
        private final NetListen      listener;
        private       HttpClient     jetty;
        private       Connection     connection;
        private       OkHttpClient   okhttp;

        private Peer() throws Exception {
            this(null);
        }

        private Peer(HttpServlet transformer) throws Exception {
            this.server.addServlet(DOCUMENT, new DocumentServlet());
            JobsServlet jobs = new JobsServlet();
            this.server.addServlet(JOBS, jobs);
            this.server.addServlet(JOBS + "/*", jobs);
            if (transformer != null) {
                this.server.addServlet(PROXY_DOCUMENT, transformer);
            }
            this.server.addFilter("/*", (request, response, chain) -> {
                response.setHeader("X-Observed-Version", request.getProtocol());
                if (StringUtils.equals(request.getProtocol(), "HTTP/1.0")) {
                    response.setHeader(HttpHeaderNames.CONNECTION, "keep-alive");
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
                    this.okhttp = this.startHttp2Peer();
                } else {
                    this.startHttp1Peer();
                }
            } catch (Exception | Error failure) {
                try {
                    this.close();
                } catch (Exception cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }

        private void startHttp1Peer() throws Exception {
            SslContextFactory.Client config = new SslContextFactory.Client();
            config.setSslContext(tls.client);
            config.setEndpointIdentificationAlgorithm("HTTPS");
            if (this.secure) {
                config.setIncludeProtocols(transport);
            }
            this.jetty = new HttpClient(config);
            this.jetty.setFollowRedirects(false);
            this.jetty.start();
            Promise.Completable<Connection> connected = new Promise.Completable<>();
            URI origin = this.uri("/");
            this.jetty.getDestination(origin.getScheme(), origin.getHost(), origin.getPort()).newConnection(connected);
            this.connection = connected.get(5, TimeUnit.SECONDS);
        }

        private OkHttpClient startHttp2Peer() {
            OkHttpClient.Builder builder = new OkHttpClient.Builder().retryOnConnectionFailure(false).followRedirects(false).callTimeout(5, TimeUnit.SECONDS);
            if (this.secure) {
                builder.sslSocketFactory(tls.client.getSocketFactory(), tls.trustManager).connectionSpecs(List.of(new ConnectionSpec.Builder(ConnectionSpec.MODERN_TLS).tlsVersions(transport).build())).protocols(List.of(Protocol.HTTP_2, Protocol.HTTP_1_1));
            } else {
                builder.protocols(List.of(Protocol.H2_PRIOR_KNOWLEDGE));
            }
            return builder.build();
        }

        private URI uri(String path) {
            return URI.create((this.secure ? "https" : "http") + "://localhost:" + this.listener.getListenPort() + path);
        }

        private Reply exchange(String path, String method, String content, Map<String, String> fields) throws Exception {
            String url = this.uri(path).toString();
            byte[] bytes = content == null ? null : content.getBytes(StandardCharsets.UTF_8);
            if (this.http2) {
                RequestBody body = bytes == null ? null : RequestBody.create(bytes, null);
                okhttp3.Request.Builder request = new okhttp3.Request.Builder().url(url).method(method, body);
                fields.forEach(request::header);
                if (body != null) {
                    request.header(HttpHeaderNames.CONTENT_TYPE, TEXT_UTF8);
                }

                try (okhttp3.Response response = this.okhttp.newCall(request.build()).execute()) {
                    assertEquals(this.secure ? Protocol.HTTP_2 : Protocol.H2_PRIOR_KNOWLEDGE, response.protocol());
                    if (this.secure) {
                        assertNotNull(response.handshake());
                        assertEquals(transport, response.handshake().tlsVersion().javaName());
                    }
                    assertEquals("HTTP/2.0", response.header("X-Observed-Version"));
                    return new Reply(response.code(), response.body().string(), response.headers()::get);
                }
            }

            Request request = this.jetty.newRequest(url).method(method).version(this.http1Version).header("Connection", "keep-alive").timeout(5, TimeUnit.SECONDS);
            fields.forEach(request::header);
            if (bytes != null) {
                request.content(new BytesContentProvider(TEXT_UTF8, bytes));
            }
            FutureResponseListener pending = new FutureResponseListener(request);
            this.connection.send(request, pending);
            ContentResponse response = pending.get(5, TimeUnit.SECONDS);
            assertEquals(this.http1Version, response.getVersion());
            assertEquals(this.http1Version.asString(), response.getHeaders().get("X-Observed-Version"));
            return new Reply(response.getStatus(), new String(response.getContent(), StandardCharsets.UTF_8), response.getHeaders()::get);
        }

        @Override
        public void close() throws Exception {
            try {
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
    }

    private static final class Reply {
        private final int status;
        private final String body;
        private final Function<String, String> fields;

        private Reply(int status, String body, Function<String, String> fields) {
            this.status = status;
            this.body = body;
            this.fields = fields;
        }

        private String field(String name) {
            return this.fields.apply(name);
        }

        public int getStatus() {
            return this.status;
        }

        public String getBody() {
            return this.body;
        }

        public Function<String, String> getFields() {
            return this.fields;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof Reply other
                && this.status == other.status
                && java.util.Objects.equals(this.body, other.body)
                && java.util.Objects.equals(this.fields, other.fields);
        }

        @Override
        public int hashCode() {
            int hash = Integer.hashCode(this.status);
            hash = 31 * hash + java.util.Objects.hashCode(this.body);
            hash = 31 * hash + java.util.Objects.hashCode(this.fields);
            return hash;
        }

        @Override
        public String toString() {
            return "Reply[status=" + this.status + ", body=" + this.body + ", fields=" + this.fields + "]";
        }
    }
}
