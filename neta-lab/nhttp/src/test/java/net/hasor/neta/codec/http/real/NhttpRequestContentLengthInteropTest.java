/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.*;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.SoConfig;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.Http2ErrorCode;
import net.hasor.neta.http.client.HttpClientConfig;
import net.hasor.neta.http.client.NetaHttpClient;
import net.hasor.nhttp.client.HttpClient;
import net.hasor.nhttp.client.HttpVersionPolicy;
import net.hasor.nhttp.request.ContentBody;
import net.hasor.nhttp.request.HttpObjectWriter;
import net.hasor.nhttp.request.Request;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.http2.api.Stream;
import org.eclipse.jetty.http2.api.server.ServerSessionListener;
import org.eclipse.jetty.http2.frames.DataFrame;
import org.eclipse.jetty.http2.frames.HeadersFrame;
import org.eclipse.jetty.http2.server.RawHTTP2ServerConnectionFactory;
import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.util.Callback;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

class NhttpRequestContentLengthInteropTest {
    private static final int         TIMEOUT = 5_000;
    private static final List<Probe> PROBES  = List.of(absent("get", "GET", Request.Builder::get), absent("head", "HEAD", b -> b.method(HttpMethod.HEAD)), absent("options", "OPTIONS", b -> b.method(HttpMethod.OPTIONS)), absent("delete", "DELETE", Request.Builder::delete), absent("trace", "TRACE", b -> b.method(HttpMethod.TRACE)), absent("unknown", "X-FIXTURE", b -> b.method("X-FIXTURE")), absent("null-body", "X-FIXTURE", b -> b.method("X-FIXTURE").body(null)), known("post-empty", "POST", "", b -> b.method(HttpMethod.POST)), known("put-empty", "PUT", "", b -> b.method(HttpMethod.PUT)),
            known("patch-empty", "PATCH", "", b -> b.method(HttpMethod.PATCH)), known("get-explicit-length", "GET", "", b -> b.get().header("cOnTeNt-LeNgTh", "0")), known("get-explicit-empty", "GET", "", b -> b.get().body(ContentBody.empty())), known("get-reused-empty", "GET", "", b -> b.get().body(new Request.Builder().url("http://example.test/").build().body())), known("extension-explicit-empty", "X-FIXTURE", "", b -> b.method("X-FIXTURE").body(ContentBody.empty())), known("post-buffered", "POST", "ABC", b -> b.post(ContentBody.text("ABC"))),
            known("post-explicit-length", "POST", "ABC", b -> b.post(ContentBody.text("ABC")).header("cOnTeNt-LeNgTh", "3")), known("extension-buffered", "X-FIXTURE", "ABC", b -> b.method("X-FIXTURE").body(ContentBody.text("ABC"))), known("post-known-stream", "POST", "ABC", b -> b.post(ContentBody.stream(new ByteArrayInputStream(ascii("ABC")), 3))), new Probe("post-unknown-stream", "POST", false, true, "ABC", b -> b.post(ContentBody.stream(() -> new ByteArrayInputStream(ascii("ABC"))))));

    @Test
    void http10WriterFramesRequests() throws Exception {
        withHttp1Peer((listener, executor) -> {
            NetManager manager = new NetManager();
            try {
                for (Probe probe : PROBES) {
                    var received = executor.submit(() -> acceptHttp1(listener, "HTTP/1.0", false));
                    NetChannel channel = manager.connectSync(new InetSocketAddress("127.0.0.1", listener.getLocalPort()), ctx -> ctx.addLastEncoder("http", new HttpRequestEncoder()), SoConfig.TCP());
                    HttpObject[] objects = new HttpObjectWriter().write(probe.request(listener.getLocalPort()), HttpVersion.HTTP_1_0);
                    channel.sendData(objects).get(TIMEOUT, TimeUnit.MILLISECONDS);
                    verify(HttpVersion.HTTP_1_0, probe, received.get(TIMEOUT, TimeUnit.MILLISECONDS));
                }
            } finally {
                manager.shutdown();
            }
        });
    }

    @ParameterizedTest
    @EnumSource(Client.class)
    void http11ClientsFrameRequests(Client client) throws Exception {
        withHttp1Peer((listener, executor) -> {
            for (Probe probe : PROBES) {
                var received = executor.submit(() -> acceptHttp1(listener, "HTTP/1.1", true));
                assertEquals(204, execute(client, HttpVersionPolicy.HTTP_1_1, probe.request(listener.getLocalPort())));
                verify(HttpVersion.HTTP_1_1, probe, received.get(TIMEOUT, TimeUnit.MILLISECONDS));
            }
        });
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void http10WriterSendsHostFirst(boolean explicitHost) throws Exception {
        withHttp1Peer((listener, executor) -> {
            NetManager manager = new NetManager();
            try {
                var received = executor.submit(() -> acceptHttp1(listener, "HTTP/1.0", false));
                int port = listener.getLocalPort();
                NetChannel channel = manager.connectSync(new InetSocketAddress("127.0.0.1", port), ctx -> ctx.addLastEncoder("http", new HttpRequestEncoder()), SoConfig.TCP());
                HttpObject[] objects = new HttpObjectWriter().write(orderedRequest(port, explicitHost), HttpVersion.HTTP_1_0);
                channel.sendData(objects).get(TIMEOUT, TimeUnit.MILLISECONDS);
                assertHostAndFieldOrder(port, received.get(TIMEOUT, TimeUnit.MILLISECONDS));
            } finally {
                manager.shutdown();
            }
        });
    }

    @ParameterizedTest
    @CsvSource({ "CURRENT_SYNC,false", "CURRENT_SYNC,true", "CURRENT_ASYNC,false", "CURRENT_ASYNC,true", "LEGACY_SYNC,false", "LEGACY_SYNC,true", "LEGACY_ASYNC,false", "LEGACY_ASYNC,true" })
    void http11ClientsSendHostFirst(Client client, boolean explicitHost) throws Exception {
        withHttp1Peer((listener, executor) -> {
            var received = executor.submit(() -> acceptHttp1(listener, "HTTP/1.1", true));
            int port = listener.getLocalPort();
            assertEquals(204, execute(client, HttpVersionPolicy.HTTP_1_1, orderedRequest(port, explicitHost)));
            assertHostAndFieldOrder(port, received.get(TIMEOUT, TimeUnit.MILLISECONDS));
        });
    }

    private static Request orderedRequest(int port, boolean explicitHost) {
        Request.Builder request = new Request.Builder().url("http://127.0.0.1:" + port + "/order").header("X-First", "one").header("Accept", "text/plain");
        if (explicitHost) {
            request.header("hOsT", "other.example");
        }
        return request.header("X-Last", "two").build();
    }

    private static void assertHostAndFieldOrder(int port, Wire wire) {
        assertEquals("GET", wire.method);
        assertEquals("/order", wire.target);
        assertEquals("127.0.0.1:" + port, wire.fields.get(HttpHeaderNames.HOST));
        assertEquals(List.of("host", "x-first", "accept", "x-last"), List.copyOf(wire.fields.keySet()).subList(0, 4));
        assertEquals("one", wire.fields.get("x-first"));
        assertEquals("text/plain", wire.fields.get("accept"));
        assertEquals("two", wire.fields.get("x-last"));
    }

    private static void withHttp1Peer(Http1Test test) throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (ServerSocket listener = new ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"))) {
            listener.setSoTimeout(TIMEOUT);
            test.verify(listener, executor);
        } finally {
            executor.shutdownNow();
        }
    }

    private static Wire acceptHttp1(ServerSocket listener, String version, boolean respond) throws IOException {
        try (Socket socket = listener.accept()) {
            socket.setSoTimeout(TIMEOUT);
            InputStream input = socket.getInputStream();
            String[] line = readLine(input).split(" ");
            assertEquals(version, line[2], "unexpected request line: " + String.join(" ", line));
            Map<String, String> fields = new LinkedHashMap<>();
            String field;
            while (StringUtils.isNotEmpty(field = readLine(input))) {
                int colon = field.indexOf(':');
                String name = field.substring(0, colon).toLowerCase(Locale.ROOT);
                String previous = fields.put(name, field.substring(colon + 1).strip());
                if (StringUtils.equals(name, HttpHeaderNames.CONTENT_LENGTH) || StringUtils.equals(name, HttpHeaderNames.HOST)) {
                    assertNull(previous, "duplicate " + name);
                }
            }
            String contentLength = fields.get(HttpHeaderNames.CONTENT_LENGTH);
            String transferEncoding = fields.get(HttpHeaderNames.TRANSFER_ENCODING);
            byte[] body;
            if (transferEncoding != null) {
                assertEquals("chunked", transferEncoding);
                body = readChunks(input);
            } else {
                int length = contentLength == null ? 0 : Integer.parseInt(contentLength);
                body = input.readNBytes(length);
                assertEquals(length, body.length, "incomplete body");
            }
            if (respond) {
                socket.getOutputStream().write(ascii("HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n"));
            }
            return new Wire(line[0], line[1], fields, body);
        }
    }

    @ParameterizedTest
    @EnumSource(Client.class)
    void http2ClientsKeepAbsentAndDeclaredLengths(Client client) throws Exception {
        Server server = new Server();
        ArrayBlockingQueue<Wire> messages = new ArrayBlockingQueue<>(1);
        AtomicInteger requestHeads = new AtomicInteger();
        RawHTTP2ServerConnectionFactory factory = new RawHTTP2ServerConnectionFactory(new HttpConfiguration(), new ServerSessionListener.Adapter() {
            @Override
            public Stream.Listener onNewStream(Stream stream, HeadersFrame headers) {
                requestHeads.incrementAndGet();
                MetaData.Request request = (MetaData.Request) headers.getMetaData();
                String length = request.getFields().get("content-length");
                String transfer = request.getFields().get("transfer-encoding");
                if (headers.isEndStream()) {
                    capture(stream, request, length, transfer, new byte[0]);
                    return new Stream.Listener.Adapter();
                }
                return new Stream.Listener.Adapter() {
                    private final ByteArrayOutputStream body = new ByteArrayOutputStream();

                    @Override
                    public void onData(Stream current, DataFrame frame, Callback callback) {
                        byte[] data = new byte[frame.getData().remaining()];
                        frame.getData().get(data);
                        this.body.writeBytes(data);
                        callback.succeeded();
                        if (frame.isEndStream()) {
                            capture(current, request, length, transfer, this.body.toByteArray());
                        }
                    }
                };
            }

            private void capture(Stream stream, MetaData.Request request, String length, String transfer, byte[] body) {
                Map<String, String> framing = new LinkedHashMap<>();
                framing.put(HttpHeaderNames.CONTENT_LENGTH, length);
                framing.put(HttpHeaderNames.TRANSFER_ENCODING, transfer);
                assertTrue(messages.offer(new Wire(request.getMethod(), request.getURI().getPath(), framing, body)), "unexpected request");
                MetaData response = new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 204, new HttpFields());
                stream.headers(new HeadersFrame(stream.getId(), response, null, true), Callback.NOOP);
            }
        });
        ServerConnector connector = new ServerConnector(server, factory);
        connector.setHost("127.0.0.1");
        connector.setPort(0);
        server.addConnector(connector);
        try {
            server.start();
            for (Probe probe : PROBES) {
                assertEquals(204, execute(client, HttpVersionPolicy.HTTP_2, probe.request(connector.getLocalPort())), probe.name);
                Wire wire = messages.poll(TIMEOUT, TimeUnit.MILLISECONDS);
                assertNotNull(wire, probe.name);
                verify(HttpVersion.HTTP_2_0, probe, wire);
            }
            for (String declared : List.of("2", "4")) {
                Request request = new Request.Builder().url("http://127.0.0.1:" + connector.getLocalPort() + "/mismatch").post(ContentBody.text("ABC")).header(HttpHeaderNames.CONTENT_LENGTH, declared).build();
                int headersBefore = requestHeads.get();
                IOException failure = assertThrows(IOException.class, () -> execute(client, HttpVersionPolicy.HTTP_2, request), declared);
                assertEquals("HTTP/2 stream 1 reset: " + Http2ErrorCode.PROTOCOL_ERROR, failure.getMessage());
                assertNull(messages.poll(200, TimeUnit.MILLISECONDS), "a mismatched request reached the peer");
                assertEquals(headersBefore, requestHeads.get(), "mismatched request HEADERS reached the peer");
            }
        } finally {
            server.stop();
        }
    }

    private static int execute(Client caller, HttpVersionPolicy policy, Request request) throws Exception {
        try {
            if (caller == Client.CURRENT_SYNC || caller == Client.CURRENT_ASYNC) {
                try (HttpClient client = HttpClient.newBuilder().versionPolicy(policy).callTimeout(TIMEOUT).build()) {
                    var call = client.newCall(request);
                    return (caller == Client.CURRENT_ASYNC ? call.executeAsync().get(TIMEOUT, TimeUnit.MILLISECONDS) : call.execute()).statusCode();
                }
            }
            HttpClientConfig config = new HttpClientConfig().versionPolicy(net.hasor.neta.http.client.HttpVersionPolicy.valueOf(policy.name())).timeoutMillis(TIMEOUT);
            try (NetaHttpClient client = new NetaHttpClient(config)) {
                return (caller == Client.LEGACY_ASYNC ? client.executeAsync(request).get(TIMEOUT, TimeUnit.MILLISECONDS) : client.execute(request)).statusCode();
            }
        } catch (ExecutionException failure) {
            if (failure.getCause() instanceof IOException cause) {
                throw cause;
            }
            throw failure;
        }
    }

    private static void verify(HttpVersion version, Probe probe, Wire wire) {
        int bytes = probe.body.length();
        String length = probe.shouldOmitLength || (probe.unknownStream && version == HttpVersion.HTTP_1_1) ? null : Integer.toString(bytes);
        String transfer = probe.unknownStream && version == HttpVersion.HTTP_1_1 ? "chunked" : null;
        assertEquals(probe.method, wire.method, probe.name);
        assertEquals("/" + probe.name, wire.target, probe.name);
        assertEquals(length, wire.fields.get(HttpHeaderNames.CONTENT_LENGTH), probe.name);
        assertEquals(transfer, wire.fields.get(HttpHeaderNames.TRANSFER_ENCODING), probe.name);
        assertArrayEquals(ascii(probe.body), wire.body, probe.name);
    }

    private enum Client {
        CURRENT_SYNC,
        CURRENT_ASYNC,
        LEGACY_SYNC,
        LEGACY_ASYNC
    }

    @FunctionalInterface
    private interface Http1Test {
        void verify(ServerSocket listener, ExecutorService executor) throws Exception;
    }

    private static Probe absent(String name, String method, Consumer<Request.Builder> configure) {
        return new Probe(name, method, true, false, "", configure);
    }

    private static Probe known(String name, String method, String body, Consumer<Request.Builder> configure) {
        return new Probe(name, method, false, false, body, configure);
    }

    private static byte[] readChunks(InputStream input) throws IOException {
        ByteArrayOutputStream contents = new ByteArrayOutputStream();
        while (true) {
            int size = Integer.parseInt(readLine(input), 16);
            if (size == 0) {
                assertTrue(StringUtils.isEmpty(readLine(input)), "unexpected chunk trailers");
                return contents.toByteArray();
            }
            byte[] chunk = input.readNBytes(size);
            assertEquals(size, chunk.length, "incomplete chunk");
            contents.writeBytes(chunk);
            assertTrue(StringUtils.isEmpty(readLine(input)), "missing chunk delimiter");
        }
    }

    private static String readLine(InputStream input) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        for (int i = 0; i < 2048; i++) {
            int value = input.read();
            if (value == -1) {
                throw new EOFException();
            }
            if (value == '\r') {
                assertEquals('\n', input.read(), "invalid line ending");
                return bytes.toString(StandardCharsets.US_ASCII);
            }
            bytes.write(value);
        }
        throw new AssertionError("header line exceeded 2048 octets");
    }

    private static byte[] ascii(String value) {
        return value.getBytes(StandardCharsets.US_ASCII);
    }

    private static final class Probe {
        private final String name;
        private final String method;
        private final boolean shouldOmitLength;
        private final boolean unknownStream;
        private final String body;
        private final Consumer<Request.Builder> configure;

        private Probe(String name, String method, boolean shouldOmitLength, boolean unknownStream, String body, Consumer<Request.Builder> configure) {
            this.name = name;
            this.method = method;
            this.shouldOmitLength = shouldOmitLength;
            this.unknownStream = unknownStream;
            this.body = body;
            this.configure = configure;
        }

        private Request request(int port) {
            Request.Builder builder = new Request.Builder().url("http://127.0.0.1:" + port + "/" + this.name);
            this.configure.accept(builder);
            return builder.build();
        }

        public String getName() {
            return this.name;
        }

        public String getMethod() {
            return this.method;
        }

        public boolean isShouldOmitLength() {
            return this.shouldOmitLength;
        }

        public boolean isUnknownStream() {
            return this.unknownStream;
        }

        public String getBody() {
            return this.body;
        }

        public Consumer<Request.Builder> getConfigure() {
            return this.configure;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof Probe other
                && java.util.Objects.equals(this.name, other.name)
                && java.util.Objects.equals(this.method, other.method)
                && this.shouldOmitLength == other.shouldOmitLength
                && this.unknownStream == other.unknownStream
                && java.util.Objects.equals(this.body, other.body)
                && java.util.Objects.equals(this.configure, other.configure);
        }

        @Override
        public int hashCode() {
            int hash = java.util.Objects.hashCode(this.name);
            hash = 31 * hash + java.util.Objects.hashCode(this.method);
            hash = 31 * hash + Boolean.hashCode(this.shouldOmitLength);
            hash = 31 * hash + Boolean.hashCode(this.unknownStream);
            hash = 31 * hash + java.util.Objects.hashCode(this.body);
            hash = 31 * hash + java.util.Objects.hashCode(this.configure);
            return hash;
        }

        @Override
        public String toString() {
            return "Probe[name=" + this.name + ", method=" + this.method + ", shouldOmitLength=" + this.shouldOmitLength + ", unknownStream=" + this.unknownStream + ", body=" + this.body + ", configure=" + this.configure + "]";
        }
    }

    private static final class Wire {
        private final String method;
        private final String target;
        private final Map<String, String> fields;
        private final byte[] body;

        private Wire(String method, String target, Map<String, String> fields, byte[] body) {
            this.method = method;
            this.target = target;
            this.fields = fields;
            this.body = body;
        }

        public String getMethod() {
            return this.method;
        }

        public String getTarget() {
            return this.target;
        }

        public Map<String, String> getFields() {
            return this.fields;
        }

        public byte[] getBody() {
            return this.body;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof Wire other
                && java.util.Objects.equals(this.method, other.method)
                && java.util.Objects.equals(this.target, other.target)
                && java.util.Objects.equals(this.fields, other.fields)
                && java.util.Objects.equals(this.body, other.body);
        }

        @Override
        public int hashCode() {
            int hash = java.util.Objects.hashCode(this.method);
            hash = 31 * hash + java.util.Objects.hashCode(this.target);
            hash = 31 * hash + java.util.Objects.hashCode(this.fields);
            hash = 31 * hash + java.util.Objects.hashCode(this.body);
            return hash;
        }

        @Override
        public String toString() {
            return "Wire[method=" + this.method + ", target=" + this.target + ", fields=" + this.fields + ", body=" + this.body + "]";
        }
    }
}
