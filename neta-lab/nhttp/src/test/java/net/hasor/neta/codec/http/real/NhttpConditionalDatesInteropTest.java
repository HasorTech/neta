/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.SoConfig;
import net.hasor.neta.codec.http.HttpRequestEncoder;
import net.hasor.neta.codec.http.HttpVersion;
import net.hasor.neta.http.client.HttpClientConfig;
import net.hasor.neta.http.client.NetaHttpClient;
import net.hasor.nhttp.client.HttpClient;
import net.hasor.nhttp.client.HttpVersionPolicy;
import net.hasor.nhttp.request.ContentBody;
import net.hasor.nhttp.request.HttpObjectWriter;
import net.hasor.nhttp.request.Request;
import org.eclipse.jetty.http2.server.HTTP2CServerConnectionFactory;
import org.eclipse.jetty.server.*;
import org.eclipse.jetty.server.handler.AbstractHandler;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class NhttpConditionalDatesInteropTest {
    private static final String          MODIFIED   = "If-MoDiFiEd-SiNcE";
    private static final String          UNMODIFIED = "iF-uNmOdIfIeD-sInCe";
    private static final String          STANDARD   = "Sun, 06 Nov 1994 08:49:37 GMT";
    private static final String          TAGS       = "\"current,variant\", W/\"previous\"";
    private static final int             TIMEOUT    = 5_000;
    private static final List<DateValue> DATES      = List.of(new DateValue(null, null), new DateValue(STANDARD, STANDARD), new DateValue("Sunday, 06-Nov-94 08:49:37 GMT", STANDARD), new DateValue("Sun Nov  6 08:49:37 1994", STANDARD), new DateValue("Sat Dec 31 23:59:60 2016", "Sat, 31 Dec 2016 23:59:60 GMT"));

    @Test
    public void http10WriterGeneratesCanonicalConditionalDates() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        NetManager manager = new NetManager();
        try (ServerSocket peer = new ServerSocket(0, 4, InetAddress.getByName("127.0.0.1"))) {
            peer.setSoTimeout(TIMEOUT);
            InetSocketAddress address = new InetSocketAddress("127.0.0.1", peer.getLocalPort());
            HttpObjectWriter writer = HttpObjectWriter.singleExchange();
            assertAll(DATES.stream().flatMap(date -> List.of(MODIFIED, UNMODIFIED).stream().map(field -> () -> {
                Request request = request(peer.getLocalPort(), field, date);
                var received = executor.submit(() -> readHttp10(peer));
                var channel = manager.connectSync(address, context -> context.addLastEncoder("http-request", new HttpRequestEncoder()), SoConfig.TCP());
                channel.sendData(writer.write(request, HttpVersion.HTTP_1_0)).get(TIMEOUT, TimeUnit.MILLISECONDS);
                verify(request, field, date, received.get(TIMEOUT, TimeUnit.MILLISECONDS), "HTTP/1.0 writer");
            })));
        } finally {
            manager.shutdown();
            executor.shutdownNow();
        }
    }

    @ParameterizedTest
    @EnumSource(value = HttpVersionPolicy.class, names = { "HTTP_1_1", "HTTP_2" })
    public void clientsGenerateCanonicalConditionalDates(HttpVersionPolicy policy) throws Exception {
        LinkedBlockingQueue<WireRequest> received = new LinkedBlockingQueue<>();
        Server server = new Server();
        boolean http2 = policy == HttpVersionPolicy.HTTP_2;
        HttpConfiguration http = new HttpConfiguration();
        ConnectionFactory factory = http2 ? new HTTP2CServerConnectionFactory(http) : new HttpConnectionFactory(http);
        ServerConnector connector = new ServerConnector(server, factory);
        connector.setHost("127.0.0.1");
        server.addConnector(connector);
        server.setHandler(new AbstractHandler() {
            @Override
            public void handle(String target, org.eclipse.jetty.server.Request base, HttpServletRequest request, HttpServletResponse response) throws java.io.IOException {
                assertEquals(http2 ? "HTTP/2.0" : "HTTP/1.1", request.getProtocol());
                byte[] body = request.getInputStream().readAllBytes();
                received.add(new WireRequest(request.getMethod(), request.getHeader(MODIFIED), request.getHeader(UNMODIFIED), request.getHeader("If-None-Match"), new String(body, StandardCharsets.US_ASCII)));
                base.setHandled(true);
                response.setStatus(204);
            }
        });
        var legacyPolicy = net.hasor.neta.http.client.HttpVersionPolicy.valueOf(policy.name());
        HttpClientConfig compatConfig = new HttpClientConfig().versionPolicy(legacyPolicy).timeoutMillis(TIMEOUT);
        server.start();
        try (HttpClient client = HttpClient.newBuilder().versionPolicy(policy).callTimeout(TIMEOUT).build(); NetaHttpClient legacy = new NetaHttpClient(compatConfig)) {
            int port = connector.getLocalPort();
            Map<String, Caller> callers = new LinkedHashMap<>();
            callers.put("current synchronous", req -> client.newCall(req).execute().statusCode());
            callers.put("current asynchronous", req -> client.newCall(req).executeAsync().get(TIMEOUT, TimeUnit.MILLISECONDS).statusCode());
            callers.put("compatible synchronous", req -> legacy.execute(req).statusCode());
            callers.put("compatible asynchronous", req -> legacy.executeAsync(req).get(TIMEOUT, TimeUnit.MILLISECONDS).statusCode());
            assertAll(DATES.stream().flatMap(date -> List.of(MODIFIED, UNMODIFIED).stream().flatMap(field -> callers.entrySet().stream().map(caller -> () -> {
                Request request = request(port, field, date);
                assertEquals(204, caller.getValue().execute(request));
                verify(request, field, date, received.poll(TIMEOUT, TimeUnit.MILLISECONDS), caller.getKey());
            }))));
        } finally {
            server.stop();
        }
    }

    private static Request request(int port, String field, DateValue date) {
        Request.Builder builder = new Request.Builder().url("http://127.0.0.1:" + port + "/report");
        if (StringUtils.equals(MODIFIED, field)) {
            builder.get().header("If-None-Match", TAGS);
        } else {
            builder.put(ContentBody.text("abc"));
        }
        if (date.supplied != null) {
            builder.header(field, date.supplied);
        }
        return builder.build();
    }

    private static WireRequest readHttp10(ServerSocket listener) throws Exception {
        try (Socket socket = listener.accept()) {
            socket.setSoTimeout(TIMEOUT);
            BufferedReader input = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
            String[] start = input.readLine().split(" ");
            assertEquals("HTTP/1.0", start[2]);
            Map<String, String> headers = new LinkedHashMap<>();
            String line;
            while (StringUtils.isNotEmpty(line = input.readLine())) {
                int colon = line.indexOf(':');
                headers.put(StringUtils.lowerCase(line.substring(0, colon), java.util.Locale.ROOT), line.substring(colon + 1).strip());
            }
            int length = Integer.parseInt(headers.getOrDefault("content-length", "0"));
            char[] body = new char[length];
            for (int i = 0; i < length; i++) {
                int value = input.read();
                assertNotEquals(-1, value);
                body[i] = (char) value;
            }
            return new WireRequest(start[0], headers.get("if-modified-since"), headers.get("if-unmodified-since"), headers.get("if-none-match"), new String(body));
        }
    }

    private static void verify(Request request, String field, DateValue date, WireRequest wire, String caller) {
        String label = caller + " " + field + " " + date.supplied;
        assertNotNull(wire, label);
        boolean modified = StringUtils.equals(MODIFIED, field);
        assertEquals(modified ? "GET" : "PUT", wire.method, label);
        assertEquals(modified ? TAGS : null, wire.entityTag, label);
        assertEquals(modified ? "" : "abc", wire.body, label);
        assertEquals(date.supplied, request.header(field), label + " caller headers");
        assertEquals(date.canonical, modified ? wire.modified : wire.unmodified, label);
        assertNull(modified ? wire.unmodified : wire.modified, label);
    }

    private interface Caller {
        int execute(Request request) throws Exception;
    }

    private static final class DateValue {
        private final String supplied;
        private final String canonical;

        private DateValue(String supplied, String canonical) {
            this.supplied = supplied;
            this.canonical = canonical;
        }

        public String getSupplied() {
            return this.supplied;
        }

        public String getCanonical() {
            return this.canonical;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof DateValue other
                && java.util.Objects.equals(this.supplied, other.supplied)
                && java.util.Objects.equals(this.canonical, other.canonical);
        }

        @Override
        public int hashCode() {
            int hash = java.util.Objects.hashCode(this.supplied);
            hash = 31 * hash + java.util.Objects.hashCode(this.canonical);
            return hash;
        }

        @Override
        public String toString() {
            return "DateValue[supplied=" + this.supplied + ", canonical=" + this.canonical + "]";
        }
    }

    private static final class WireRequest {
        private final String method;
        private final String modified;
        private final String unmodified;
        private final String entityTag;
        private final String body;

        private WireRequest(String method, String modified, String unmodified, String entityTag, String body) {
            this.method = method;
            this.modified = modified;
            this.unmodified = unmodified;
            this.entityTag = entityTag;
            this.body = body;
        }

        public String getMethod() {
            return this.method;
        }

        public String getModified() {
            return this.modified;
        }

        public String getUnmodified() {
            return this.unmodified;
        }

        public String getEntityTag() {
            return this.entityTag;
        }

        public String getBody() {
            return this.body;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof WireRequest other
                && java.util.Objects.equals(this.method, other.method)
                && java.util.Objects.equals(this.modified, other.modified)
                && java.util.Objects.equals(this.unmodified, other.unmodified)
                && java.util.Objects.equals(this.entityTag, other.entityTag)
                && java.util.Objects.equals(this.body, other.body);
        }

        @Override
        public int hashCode() {
            int hash = java.util.Objects.hashCode(this.method);
            hash = 31 * hash + java.util.Objects.hashCode(this.modified);
            hash = 31 * hash + java.util.Objects.hashCode(this.unmodified);
            hash = 31 * hash + java.util.Objects.hashCode(this.entityTag);
            hash = 31 * hash + java.util.Objects.hashCode(this.body);
            return hash;
        }

        @Override
        public String toString() {
            return "WireRequest[method=" + this.method + ", modified=" + this.modified + ", unmodified=" + this.unmodified + ", entityTag=" + this.entityTag + ", body=" + this.body + "]";
        }
    }
}
