/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.*;
import net.hasor.nhttp.server.connector.ResponseDateObservation;
import okhttp3.ConnectionSpec;
import okhttp3.OkHttpClient;
import okhttp3.Protocol;
import okhttp3.RequestBody;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.api.ContentResponse;
import org.eclipse.jetty.client.api.Request;
import org.eclipse.jetty.client.util.BytesContentProvider;
import org.eclipse.jetty.http.HttpVersion;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "transport={0},version={1}", quoteTextArguments = false)
@MethodSource("parameters")
public class ServletDateInteropTest {
    private static final String            EXPLICIT_DATE = "Sun, 06 Nov 1994 08:49:37 GMT";
    private static final String            LONG_DELAY    = "00092233720368547758081234567890";
    private static       ServletInteropTls tls;
    private final        String            transport;
    private final        String            version;

    public static Collection<Object[]> parameters() {
        List<Object[]> cases = new ArrayList<>();
        for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            for (String version : new String[] { "HTTP/1.0", "HTTP/1.1", "HTTP/2.0" }) {
                cases.add(new Object[] { transport, version });
            }
        }

        return cases;
    }

    public ServletDateInteropTest(String transport, String version) {
        this.transport = transport;
        this.version = version;
    }

    @BeforeAll
    public static void prepareTrust() throws Exception {
        tls = ServletInteropTls.create();
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void bufferedResponsesHaveOneCurrentDate() throws Exception {
        try (Peer peer = new Peer()) {
            for (int status : new int[] { 200, 201, 204, 301, 304, 400, 404, 500 }) {
                try {
                    peer.exchange("/" + status, status, false, null);
                } catch (Exception failure) {
                    throw new AssertionError("status=" + status, failure);
                }
            }
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void streamingResponseHasOneDate() throws Exception {
        try (Peer peer = new Peer()) {
            peer.exchange("/stream", 200, false, null);
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void notModifiedPreservesExplicitRepresentationLength() throws Exception {
        try (Peer peer = new Peer()) {
            peer.exchange("/not-modified-length", 304, false, null);
            peer.exchange("/not-modified-field", 304, false, null);
            peer.exchange("/200", 200, false, null);
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void applicationDateIsPreservedWithoutDuplication() throws Exception {
        try (Peer peer = new Peer()) {
            peer.exchange("/explicit", 200, false, EXPLICIT_DATE);
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void applicationDateUsesTheSenderFormat() throws Exception {
        try (Peer peer = new Peer()) {
            peer.exchange("/asctime-date", 200, false, EXPLICIT_DATE);
            peer.exchange("/rfc850-date", 200, false, EXPLICIT_DATE);
            peer.exchange("/invalid-date", 200, false, null);
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void servletErrorsAndRedirectsHaveDates() throws Exception {
        try (Peer peer = new Peer()) {
            peer.exchange("/error", 400, false, null);
            peer.exchange("/redirect", 302, false, null);
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void retryAfterUsesDelaySecondsOrImfFixdate() throws Exception {
        try (Peer peer = new Peer()) {
            peer.exchange("/retry-after-redirect", 302, false, null, EXPLICIT_DATE);
            peer.exchange("/retry-after-leap-second", 503, false, null, "Tue, 30 Jun 2015 23:59:60 GMT");
            peer.exchange("/retry-after-imf-fixdate", 503, false, null, EXPLICIT_DATE);
            peer.exchange("/retry-after-long-delay", 429, false, null, LONG_DELAY);
            peer.exchange("/retry-after-zero", 429, false, null, "0");
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void invalidRetryAfterDoesNotReplaceOrAppend() throws Exception {
        try (Peer peer = new Peer()) {
            peer.exchange("/retry-after-invalid", 503, false, null, "120");
        }
    }

    private static void setRetryAfterResponse(String path, ServletResponse response) throws IOException {
        if (StringUtils.equals("/retry-after-redirect", path)) {
            response.addHeader("rEtRy-AfTeR", "Sunday, 06-Nov-94 08:49:37 GMT");
            response.sendRedirect("/200");
            return;
        }

        response.setStatus(503);
        if (StringUtils.equals("/retry-after-leap-second", path)) {
            response.setHeader("Retry-After", "Tue Jun 30 23:59:60 2015");
        } else if (StringUtils.equals("/retry-after-imf-fixdate", path)) {
            response.setHeader("Retry-After", EXPLICIT_DATE);
        } else if (StringUtils.equals("/retry-after-long-delay", path)) {
            response.setStatus(429);
            response.setHeader("Retry-After", " \t" + LONG_DELAY + "\t ");
        } else if (StringUtils.equals("/retry-after-zero", path)) {
            response.setStatus(429);
            response.setHeader("Retry-After", "0");
        } else {
            response.setHeader("Retry-After", "120");
            for (String invalid : new String[] { null, "", "-1", "+1", "4.2", "1, 2", "ten seconds", "Mon, 06 Nov 1994 08:49:37 GMT" }) {
                assertThrows(IllegalArgumentException.class, () -> response.setHeader("rEtRy-AfTeR", invalid));
                assertThrows(IllegalArgumentException.class, () -> response.addHeader("ReTrY-aFtEr", invalid));
                assertEquals(List.of("120"), List.copyOf(response.getHeaders("Retry-After")));
                assertEquals(503, response.getStatus());
                assertFalse(response.isCommitted());
            }
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void connectorRejectionHasDateWithoutServletDispatch() throws Exception {
        try (Peer peer = new Peer()) {
            peer.exchange("/upload", 413, true, null);
            assertEquals(0, peer.dispatched.get());
            peer.exchange("/200", 200, false, null);
            assertEquals(1, peer.dispatched.get());
        }
    }

    private final class Peer implements AutoCloseable {
        private final boolean        secure     = !StringUtils.equals("TCP", transport);
        private final boolean        http2      = StringUtils.equals("HTTP/2.0", version);
        private final NetaHttpServer server     = new NetaHttpServer().http2(true).maxContentLength(1);
        private final AtomicInteger  dispatched = new AtomicInteger();
        private       HttpClient     jetty;
        private       OkHttpClient   okhttp;
        private final String         url;

        private Peer() throws Exception {
            this.server.addServlet("/*", new HttpServlet() {
                @Override
                public void service(ServletRequest request, ServletResponse response) throws IOException {
                    dispatched.incrementAndGet();
                    response.setHeader("X-Observed-Version", request.getProtocol());
                    response.setHeader("X-Observed-Secure", Boolean.toString(request.isSecure()));
                    String path = request.getRequestPath();
                    if (StringUtils.equals("/error", path)) {
                        response.sendError(400, "rejected");
                    } else if (StringUtils.equals("/redirect", path)) {
                        response.sendRedirect("/200");
                    } else if (StringUtils.equals("/stream", path)) {
                        response.write("first");
                        response.flushBuffer();
                        response.write("last");
                    } else if (StringUtils.equals("/explicit", path)) {
                        response.setHeader("dAtE", EXPLICIT_DATE);
                        response.write("explicit");
                    } else if (StringUtils.equals("/asctime-date", path)) {
                        String value = "Sun Nov  6 08:49:37 1994";
                        response.setHeader("Date", value);
                        response.flushBuffer();
                        assertEquals(value, response.getHeader("Date"));
                        response.write("explicit");
                    } else if (StringUtils.equals("/rfc850-date", path)) {
                        response.setHeader("Date", "Sunday, 06-Nov-94 08:49:37 GMT");
                        response.write("explicit");
                    } else if (StringUtils.equals("/invalid-date", path)) {
                        response.setHeader("Date", "invalid-date");
                        response.write("fallback");
                    } else if (path.startsWith("/retry-after-")) {
                        setRetryAfterResponse(path, response);
                    } else if (path.startsWith("/not-modified-")) {
                        response.setStatus(304);
                        if (path.endsWith("length")) {
                            response.setContentLength(42);
                        } else {
                            response.setHeader("Content-Length", "42");
                        }
                    } else {
                        int status = Integer.parseInt(path.substring(1));
                        response.setStatus(status);
                        if (status != 204 && status != 304) {
                            response.write("body");
                        }
                    }
                }
            });
            SslConfig ssl = new SslConfig();
            ssl.setSslContext(tls.server);
            ssl.setProtocols(new String[] { this.secure ? transport : "TLSv1.3" });
            this.server.ssl(ssl);
            try {
                NetListen listener = ServletTestTransport.start(this.server, this.secure);
                this.url = (this.secure ? "https" : "http") + "://localhost:" + listener.getListenPort();

                if (this.http2) {
                    OkHttpClient.Builder builder = new OkHttpClient.Builder().retryOnConnectionFailure(false).followRedirects(false).connectTimeout(5, TimeUnit.SECONDS).readTimeout(5, TimeUnit.SECONDS).callTimeout(5, TimeUnit.SECONDS);
                    if (this.secure) {
                        builder.sslSocketFactory(tls.client.getSocketFactory(), tls.trustManager).connectionSpecs(List.of(new ConnectionSpec.Builder(ConnectionSpec.MODERN_TLS).tlsVersions(transport).build())).protocols(List.of(Protocol.HTTP_2, Protocol.HTTP_1_1));
                    } else {
                        builder.protocols(List.of(Protocol.H2_PRIOR_KNOWLEDGE));
                    }
                    this.okhttp = builder.build();
                } else {
                    SslContextFactory.Client clientSsl = new SslContextFactory.Client();
                    clientSsl.setSslContext(tls.client);
                    clientSsl.setEndpointIdentificationAlgorithm("HTTPS");
                    if (this.secure) {
                        clientSsl.setIncludeProtocols(transport);
                    }
                    this.jetty = new HttpClient(clientSsl);
                    this.jetty.setFollowRedirects(false);
                    this.jetty.start();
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

        private void exchange(String path, int status, boolean upload, String explicit) throws Exception {
            exchange(path, status, upload, explicit, null);
        }

        private void exchange(String path, int status, boolean upload, String explicit, String expectedRetryAfter) throws Exception {
            ResponseDateObservation dateObservation = new ResponseDateObservation();
            List<String> dates;
            List<String> retryAfter;
            String body;
            String contentLength;

            if (this.http2) {
                okhttp3.Request.Builder builder = new okhttp3.Request.Builder().url(this.url + path);
                if (upload) {
                    builder.post(RequestBody.create(new byte[] { 1, 2 }, null));
                }
                try (okhttp3.Response response = this.okhttp.newCall(builder.build()).execute()) {
                    assertEquals(this.secure ? Protocol.HTTP_2 : Protocol.H2_PRIOR_KNOWLEDGE, response.protocol());
                    if (this.secure) {
                        assertEquals(transport, response.handshake().tlsVersion().javaName());
                    }
                    assertEquals(status, response.code());
                    dates = response.headers("Date");
                    retryAfter = response.headers("Retry-After");
                    contentLength = response.header("Content-Length");
                    body = response.body().string();
                    if (!upload) {
                        assertEquals(version, response.header("X-Observed-Version"));
                        assertEquals(Boolean.toString(this.secure), response.header("X-Observed-Secure"));
                    }
                }
            } else {
                HttpVersion wireVersion = StringUtils.equals("HTTP/1.0", version) ? HttpVersion.HTTP_1_0 : HttpVersion.HTTP_1_1;
                Request request = this.jetty.newRequest(this.url + path).version(wireVersion).timeout(5, TimeUnit.SECONDS);
                if (upload) {
                    request.method("POST").content(new BytesContentProvider(new byte[] { 1, 2 }));
                }
                ContentResponse response = request.send();
                assertEquals(wireVersion, response.getVersion());
                assertEquals(status, response.getStatus());
                dates = response.getHeaders().getValuesList("Date");
                retryAfter = response.getHeaders().getValuesList("Retry-After");
                contentLength = response.getHeaders().get("Content-Length");
                body = response.getContentAsString();
                if (!upload) {
                    assertEquals(version, response.getHeaders().get("X-Observed-Version"));
                    assertEquals(Boolean.toString(this.secure), response.getHeaders().get("X-Observed-Secure"));
                }
            }
            if (StringUtils.equals("/stream", path)) {
                assertEquals("firstlast", body);
            }
            if (status == 204 || status == 304) {
                assertEquals("", body);
                if (path.startsWith("/not-modified-")) {
                    assertEquals("42", contentLength);
                } else {
                    assertNull(contentLength);
                }
            }
            if (explicit == null) {
                dateObservation.assertCurrentDate(dates);
            } else {
                assertEquals(List.of(explicit), dates);
            }
            if (expectedRetryAfter != null) {
                assertEquals(List.of(expectedRetryAfter), retryAfter);
            }
        }

        @Override
        public void close() throws Exception {
            try {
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
}
