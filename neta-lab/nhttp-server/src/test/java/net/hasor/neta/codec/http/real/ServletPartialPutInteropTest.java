/*
 * Copyright 2008-2009 the original author or authors.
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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.nhttp.server.HttpServlet;
import net.hasor.nhttp.server.NetaHttpServer;
import net.hasor.nhttp.server.ServletRequest;
import net.hasor.nhttp.server.ServletResponse;
import okhttp3.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(value = 20, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class ServletPartialPutInteropTest {
    private static final String    INITIAL = "ABCDEFGH";
    private static final String    RANGE   = "bytes 2-3/8";
    private static final String    PART    = "XY";
    private static final MediaType TEXT    = MediaType.get("text/plain; charset=UTF-8");

    @ParameterizedTest
    @EnumSource(value = Protocol.class, names = { "HTTP_1_0", "HTTP_1_1", "H2_PRIOR_KNOWLEDGE" })
    public void fullReplacementResourceRejectsPartialPutBeforeWriting(Protocol protocol) throws Exception {
        // Inherited doPut implementations also use the standard dispatch policy.
        ReplacementResource resource = new ReplacementResource() {
        };
        try (Peer peer = new Peer(protocol, resource)) {
            Reply rejected = peer.put(PART, RANGE);
            Reply current = peer.get();
            assertAll(() -> assertEquals(400, rejected.status), () -> assertEquals(0, resource.writes.get()), () -> assertEquals(200, current.status), () -> assertEquals(INITIAL, current.body));
        }
    }

    @ParameterizedTest
    @EnumSource(value = Protocol.class, names = { "HTTP_1_0", "HTTP_1_1", "H2_PRIOR_KNOWLEDGE" })
    public void fullPutAndOptedInPartialPutUpdateTheirResources(Protocol protocol) throws Exception {
        ReplacementResource replacement = new ReplacementResource();
        try (Peer peer = new Peer(protocol, replacement)) {
            assertEquals(204, peer.put("NEWVALUE", null).status);
            assertEquals("NEWVALUE", peer.get().body);
            assertEquals(1, replacement.writes.get());
        }

        Resource partial = new Resource() {
            @Override
            protected boolean supportsPartialPut(ServletRequest request) {
                return StringUtils.equals("/document", request.getRequestPath());
            }

            @Override
            protected void doPut(ServletRequest request, ServletResponse response) {
                this.applyAgreedPartialPut(request, response);
            }
        };
        try (Peer peer = new Peer(protocol, partial)) {
            Reply modified = peer.put(PART, RANGE);
            assertEquals(204, modified.status);
            assertEquals(RANGE, modified.headers.get("X-Seen-Range"));
            assertEquals("ABXYEFGH", peer.get().body);
        }
    }

    @ParameterizedTest
    @EnumSource(value = Protocol.class, names = { "HTTP_1_0", "HTTP_1_1", "H2_PRIOR_KNOWLEDGE" })
    public void absentPutImplementationKeepsMethodNotAllowed(Protocol protocol) throws Exception {
        try (Peer peer = new Peer(protocol, new Resource() {
        })) {
            Reply response = peer.put(PART, RANGE);
            assertEquals(405, response.status);
            assertEquals("GET, HEAD, OPTIONS", response.headers.get("Allow"));
            assertEquals(INITIAL, peer.get().body);
        }
    }

    @ParameterizedTest
    @EnumSource(value = Protocol.class, names = { "HTTP_1_0", "HTTP_1_1", "H2_PRIOR_KNOWLEDGE" })
    public void applicationOwnedDispatchCanApplyItsAgreedPartialPut(Protocol protocol) throws Exception {
        Resource customDispatch = new Resource() {
            @Override
            public void service(ServletRequest request, ServletResponse response) throws IOException {
                if (StringUtils.equals("PUT", request.getMethod())) {
                    this.applyAgreedPartialPut(request, response);
                } else {
                    super.service(request, response);
                }
            }
        };
        try (Peer peer = new Peer(protocol, customDispatch)) {
            assertEquals(204, peer.put(PART, RANGE).status);
            assertEquals("ABXYEFGH", peer.get().body);
        }
    }

    private abstract static class Resource extends HttpServlet {
        protected final AtomicReference<String> state = new AtomicReference<>(INITIAL);

        @Override
        protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
            response.setContentType(TEXT.toString());
            response.write(this.state.get());
        }

        protected final void applyAgreedPartialPut(ServletRequest request, ServletResponse response) {
            assertEquals(RANGE, request.getHeader(HttpHeaderNames.CONTENT_RANGE));
            String part = request.getBodyAsString();
            assertEquals(PART, part);
            this.state.updateAndGet(current -> current.substring(0, 2) + part + current.substring(4));
            response.setHeader("X-Seen-Range", request.getHeader(HttpHeaderNames.CONTENT_RANGE));
            response.setStatus(204);
        }
    }

    private static class ReplacementResource extends Resource {
        private final AtomicInteger writes = new AtomicInteger();

        @Override
        protected void doPut(ServletRequest request, ServletResponse response) {
            this.state.set(request.getBodyAsString());
            this.writes.incrementAndGet();
            response.setStatus(204);
        }
    }

    private static final class Peer implements AutoCloseable {
        private final NetaHttpServer server = new NetaHttpServer().http2(true);
        private final Protocol       protocol;
        private final OkHttpClient   client;
        private final int            port;

        private Peer(Protocol protocol, HttpServlet servlet) throws Exception {
            this.protocol = protocol;
            this.client = new OkHttpClient.Builder().protocols(List.of(protocol == Protocol.HTTP_1_0 ? Protocol.HTTP_1_1 : protocol)).callTimeout(5, TimeUnit.SECONDS).retryOnConnectionFailure(false).build();
            this.server.addServlet("/document", servlet);
            try {
                this.server.start(new InetSocketAddress("127.0.0.1", 0));
                this.port = this.server.getLocalAddress().getPort();
            } catch (Exception failure) {
                this.close();
                throw failure;
            }
        }

        private Reply get() throws IOException {
            return this.exchange("GET", null, null);
        }

        private Reply put(String body, String contentRange) throws IOException {
            return this.exchange("PUT", body, contentRange);
        }

        private Reply exchange(String method, String body, String contentRange) throws IOException {
            if (this.protocol == Protocol.HTTP_1_0) {
                return this.exchangeHttp10(method, body, contentRange);
            }
            Request.Builder request = new Request.Builder().url("http://127.0.0.1:" + this.port + "/document");
            request.method(method, body == null ? null : RequestBody.create(body, TEXT));
            if (contentRange != null) {
                request.header(HttpHeaderNames.CONTENT_RANGE, contentRange);
            }
            try (Response response = this.client.newCall(request.build()).execute()) {
                assertEquals(this.protocol, response.protocol());
                return new Reply(response.code(), response.headers(), response.body() == null ? "" : response.body().string());
            }
        }

        private Reply exchangeHttp10(String method, String body, String contentRange) throws IOException {
            try (Socket socket = new Socket()) {
                socket.connect(new InetSocketAddress("127.0.0.1", this.port), 5_000);
                socket.setSoTimeout(5_000);
                StringBuilder request = new StringBuilder(method).append(" /document HTTP/1.0\r\nHost: 127.0.0.1\r\nConnection: close\r\n");
                byte[] data = body == null ? new byte[0] : body.getBytes(StandardCharsets.US_ASCII);
                if (body != null) {
                    request.append("Content-Type: ").append(TEXT).append("\r\nContent-Length: ").append(data.length).append("\r\n");
                }
                if (contentRange != null) {
                    request.append("Content-Range: ").append(contentRange).append("\r\n");
                }
                socket.getOutputStream().write(request.append("\r\n").toString().getBytes(StandardCharsets.US_ASCII));
                socket.getOutputStream().write(data);
                String reply = new String(socket.getInputStream().readAllBytes(), StandardCharsets.ISO_8859_1);
                int bodyStart = reply.indexOf("\r\n\r\n");
                assertTrue(bodyStart >= 0, reply);
                String[] headers = reply.substring(0, bodyStart).split("\r\n");
                String[] line = headers[0].split(" ", 3);
                assertEquals("HTTP/1.0", line[0]);
                List<String> fields = new ArrayList<>();
                for (int i = 1; i < headers.length; i++) {
                    fields.add(StringUtils.substringBefore(headers[i], ":"));
                    fields.add(StringUtils.strip(StringUtils.substringAfter(headers[i], ":"), " \t"));
                }
                return new Reply(Integer.parseInt(line[1]), Headers.of(fields.toArray(String[]::new)), reply.substring(bodyStart + 4));
            }
        }

        @Override
        public void close() {
            this.client.connectionPool().evictAll();
            this.client.dispatcher().executorService().shutdownNow();
            this.server.stop();
        }
    }

    private static final class Reply {
        private final int status;
        private final Headers headers;
        private final String body;

        private Reply(int status, Headers headers, String body) {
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

        public String getBody() {
            return this.body;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof Reply other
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
            return "Reply[status=" + this.status + ", headers=" + this.headers + ", body=" + this.body + "]";
        }
    }
}
