/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.*;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.api.Connection;
import org.eclipse.jetty.client.api.ContentResponse;
import org.eclipse.jetty.client.api.Request;
import org.eclipse.jetty.client.util.FutureResponseListener;
import org.eclipse.jetty.http.BadMessageException;
import org.eclipse.jetty.http.HttpField;
import org.eclipse.jetty.http.HttpParser;
import org.eclipse.jetty.http.HttpVersion;
import org.eclipse.jetty.util.Promise;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "transport={0},version={1}", quoteTextArguments = false)
@MethodSource("parameters")
public class Http1TargetAuthorityInteropTest {
    private static ServletInteropTls tls;

    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1 }) {
                result.add(new Object[] { transport, version });
            }
        }

        return result;
    }

    private final String      transport;
    private final HttpVersion version;

    public Http1TargetAuthorityInteropTest(String transport, HttpVersion version) {
        this.transport = transport;
        this.version = version;
    }

    @BeforeAll
    public static void trust() throws Exception {
        tls = ServletInteropTls.create();
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void httpsOriginUsesTheNegotiatedCertificateBeforeDispatch() throws Exception {
        try (Peer peer = new Peer()) {
            for (String target : new String[] { "https://actual.test/inspect", "HtTpS://actual.test/inspect", "/inspect" }) {
                int before = peer.accepted.get();
                ParsedResponse response = peer.raw(target, target.startsWith("/") ? "actual.test" : "localhost");
                boolean reject = peer.secure || !target.startsWith("/");
                assertEquals(reject ? 421 : 200, response.status, target);
                assertEquals(before + (reject ? 0 : 1), peer.accepted.get(), "unauthorized origin reached servlet");
            }
            if (peer.secure) {
                for (String host : new String[] { "localhost", "LOCALHOST:443", "%6cocalhost", "127.0.0.1" }) {
                    assertEquals(200, peer.raw("https://" + host + "/inspect", "ignored.test").status, host);
                    assertEquals(200, peer.raw("/inspect", host).status, host);
                }
            }
            int before = peer.accepted.get();
            assertEquals(403, peer.raw("CONNECT", "actual.test:443", "actual.test:443").status);
            assertEquals(before + 1, peer.accepted.get(), "CONNECT destination is not this server's HTTPS origin");
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void absentAuthorityDoesNotBorrowTheTlsCertificateName() throws Exception {
        try (Peer peer = new Peer()) {
            for (String host : new String[] { null, "" }) {
                int before = peer.accepted.get();
                ParsedResponse response = peer.raw("/inspect", host);
                int expected = host == null && version == HttpVersion.HTTP_1_1 ? 400 : peer.secure ? 421 : 200;
                assertEquals(expected, response.status, "Host=" + host);
                assertEquals(before + (expected == 200 ? 1 : 0), peer.accepted.get());
                if (expected == 200) {
                    assertEquals(expected("/inspect", "/inspect", null, null, 80, "http", false, host), response.body());
                }
            }
            assertEquals(200, peer.raw("/inspect", "localhost").status);
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeJettyAbsoluteRequestsUseTargetAuthorityAndAllowAFollowingOriginRequest() throws Exception {
        try (Peer peer = new Peer()) {
            Promise.Completable<Connection> connected = new Promise.Completable<>();
            peer.client.getDestination(peer.scheme(), "localhost", peer.listener.getListenPort()).newConnection(connected);
            Connection connection = connected.get(5, TimeUnit.SECONDS);
            try {
                for (String host : new String[] { "actual.test", "[2001:db8::1]" }) {
                    String target = "http://" + host + ":8081/inspect?x=%2F";
                    Request request = peer.client.newRequest(target).path(target).version(version).header("Host", "ignored.test:99").header("Connection", "keep-alive").timeout(5, TimeUnit.SECONDS);
                    ContentResponse response = send(connection, request);
                    assertEquals(200, response.getStatus(), response.getContentAsString());
                    assertEquals("keep-alive", response.getHeaders().get("Connection"));
                    assertEquals(expected(target, "/inspect", "x=%2F", host, 8081, "http", peer.secure, "ignored.test:99"), response.getContentAsString());
                }
                String name = peer.secure ? "localhost" : "[2001:db8::2]";
                String host = name + ":9090";
                Request next = peer.client.newRequest(peer.url("/inspect?last=")).version(version).header("Host", host).header("Connection", "keep-alive").timeout(5, TimeUnit.SECONDS);
                ContentResponse response = send(connection, next);
                assertEquals(200, response.getStatus(), response.getContentAsString());
                assertEquals(expected("/inspect?last=", "/inspect", "last=", name, 9090, peer.scheme(), peer.secure, host), response.getContentAsString());
            } finally {
                connection.close();
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rawAbsoluteFormsPreserveEmptyQueryAndIpvFutureThroughJettyResponseParsing() throws Exception {
        try (Peer peer = new Peer()) {
            for (String[] form : new String[][] { { "https://localhost", "/", "null", "localhost", "443", "https" }, { "https://localhost?", "/", "", "localhost", "443", "https" }, { "http://[v1.a:b]:8087/inspect?q=%2f", "/inspect", "q=%2f", "[v1.a:b]", "8087", "http" }, { "http://%41.example:/inspect", "/inspect", "null", "%41.example", "80", "http" } }) {
                ParsedResponse response = peer.raw(form[0], "ignored.test:99");
                if (!peer.secure && form[0].startsWith("https:")) {
                    assertEquals(421, response.status, response.body());
                    continue;
                }

                assertEquals(200, response.status, response.body());
                assertEquals(expected(form[0], form[1], form[2], form[3], Integer.parseInt(form[4]), form[5], peer.secure, "ignored.test:99"), response.body());
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void anUnrepresentableEffectivePortIsRejectedInsteadOfUsingPort80Or443() throws Exception {
        try (Peer peer = new Peer()) {
            for (boolean absolute : new boolean[] { false, true }) {
                ParsedResponse response = peer.raw(absolute ? "http://localhost:2147483648/inspect" : "/inspect", absolute ? "ignored.test" : "localhost:2147483648");
                assertEquals(400, response.status, response.body());
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rawOriginPathsDoNotAcquireAnAuthorityFromTheirDoubleSlashPrefix() throws Exception {
        try (Peer peer = new Peer()) {
            String target = "//not-an-authority/inspect?x=http://other.test/";
            String host = peer.secure ? "127.0.0.1" : "[::1]";
            ParsedResponse response = peer.raw(target, host + ":8088");
            assertEquals(200, response.status, response.body());
            assertEquals(expected(target, "//not-an-authority/inspect", "x=http://other.test/", host, 8088, peer.scheme(), peer.secure, host + ":8088"), response.body());
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void emptyAbsoluteOptionsPathDoesNotSelectTheSlashResource() throws Exception {
        try (Peer peer = new Peer()) {
            for (String suffix : new String[] { "", "?", "?x=%2F" }) {
                String target = peer.scheme() + "://localhost:" + peer.listener.getListenPort() + suffix;
                ParsedResponse response = peer.raw("OPTIONS", target, "ignored.test:99");
                assertEquals(200, response.status, response.body());
                assertEquals("OPTIONS", response.allow);
                assertEquals("server\n" + expected(target, "", StringUtils.isEmpty(suffix) ? null : suffix.substring(1), "localhost", peer.listener.getListenPort(), peer.scheme(), peer.secure, "ignored.test:99"), response.body());
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void asteriskOptionsSelectsTheConfiguredServerWideHandler() throws Exception {
        try (Peer peer = new Peer()) {
            String host = "localhost:" + peer.listener.getListenPort();
            ParsedResponse response = peer.raw("OPTIONS", "*", host);
            assertEquals(200, response.status, response.body());
            assertEquals("OPTIONS", response.allow);
            assertEquals("server\n" + expected("*", "*", null, "localhost", peer.listener.getListenPort(), peer.scheme(), peer.secure, host), response.body());
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void slashOptionsRemainsAResourceRequestWithItsOriginalQuery() throws Exception {
        try (Peer peer = new Peer()) {
            String host = "localhost:" + peer.listener.getListenPort();
            for (String suffix : new String[] { "/", "/?", "/?x=%2F" }) {
                for (boolean absolute : new boolean[] { false, true }) {
                    String target = absolute ? peer.scheme() + "://" + host + suffix : suffix;
                    ParsedResponse response = peer.raw("OPTIONS", target, host);
                    assertEquals(200, response.status, response.body());
                    assertEquals("GET, HEAD, OPTIONS", response.allow);
                    String query = suffix.contains("?") ? suffix.substring(2) : null;
                    assertEquals("root\n" + expected(target, "/", query, "localhost", peer.listener.getListenPort(), peer.scheme(), peer.secure, host), response.body());
                }
            }
        }
    }

    private static void writeOptions(String label, ServletRequest request, ServletResponse response) throws IOException {
        response.setHeader("Allow", StringUtils.equals(label, "root") ? "GET, HEAD, OPTIONS" : "OPTIONS");
        response.write(label + "\n" + expected(request.getRequestURI(), request.getRequestPath(), request.getQueryString(), request.getHost(), request.getPort(), request.getScheme(), request.isSecure(), request.getHeader("Host")));
    }

    private static ContentResponse send(Connection connection, Request request) throws Exception {
        FutureResponseListener response = new FutureResponseListener(request);
        connection.send(request, response);
        return response.get(5, TimeUnit.SECONDS);
    }

    private static String expected(String target, String path, String query, String host, int port, String scheme, boolean secure, String rawHost) {
        return target + "\n" + path + "\n" + query + "\n" + host + "\n" + port + "\n" + scheme + "\n" + secure + "\n" + rawHost;
    }

    private final class Peer implements AutoCloseable {
        private final boolean        secure   = !StringUtils.equals(transport, "TCP");
        private final NetaHttpServer server   = new NetaHttpServer().http2(false);
        private final AtomicInteger  accepted = new AtomicInteger();
        private final HttpClient     client;
        private final NetListen      listener;

        private Peer() throws Exception {
            HttpServlet inspect = new HttpServlet() {
                @Override
                protected void doOptions(ServletRequest request, ServletResponse response) throws IOException {
                    writeOptions("root", request, response);
                }

                @Override
                protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                    accepted.incrementAndGet();
                    if (StringUtils.equalsIgnoreCase("keep-alive", request.getHeader("Connection"))) {
                        response.setHeader("Connection", "keep-alive");
                    }
                    response.write(expected(request.getRequestURI(), request.getRequestPath(), request.getQueryString(), request.getHost(), request.getPort(), request.getScheme(), request.isSecure(), request.getHeader("Host")));
                }
            };
            this.server.addServlet("/inspect", inspect);
            this.server.addServlet("/", inspect);
            this.server.addServlet("//not-an-authority/inspect", inspect);
            HttpServlet serverOptions = new HttpServlet() {
                @Override
                public void service(ServletRequest request, ServletResponse response) throws IOException {
                    if (StringUtils.equals("CONNECT", request.getMethod())) {
                        accepted.incrementAndGet();
                        response.setStatus(403);
                        response.write("tunnel refused by application");
                    } else {
                        super.service(request, response);
                    }
                }

                @Override
                protected void doOptions(ServletRequest request, ServletResponse response) throws IOException {
                    writeOptions("server", request, response);
                }
            };
            this.server.addServlet("", serverOptions);
            this.server.addServlet("*", serverOptions);

            SslContextFactory.Client ssl = new SslContextFactory.Client();
            ssl.setSslContext(tls.client);
            ssl.setEndpointIdentificationAlgorithm("HTTPS");
            if (this.secure) {
                ssl.setIncludeProtocols(transport);
                SslConfig config = new SslConfig();
                config.setSslContext(tls.server);
                config.setProtocols(new String[] { transport });
                this.server.ssl(config);
            }
            this.client = new HttpClient(ssl);
            try {
                this.client.start();
                this.listener = ServletTestTransport.start(this.server, this.secure);
            } catch (Exception failure) {
                close();
                throw failure;
            }
        }

        private String scheme() {
            return this.secure ? "https" : "http";
        }

        private String url(String path) {
            return scheme() + "://localhost:" + this.listener.getListenPort() + path;
        }

        private ParsedResponse raw(String target, String host) throws Exception {
            return raw("GET", target, host);
        }

        private ParsedResponse raw(String method, String target, String host) throws Exception {
            try (Socket socket = this.secure ? tls.client.getSocketFactory().createSocket("localhost", this.listener.getListenPort()) : new Socket("localhost", this.listener.getListenPort())) {
                socket.setSoTimeout(5000);
                if (socket instanceof SSLSocket ssl) {
                    ssl.setEnabledProtocols(new String[] { transport });
                    SSLParameters parameters = ssl.getSSLParameters();
                    parameters.setEndpointIdentificationAlgorithm("HTTPS");
                    parameters.setApplicationProtocols(new String[] { "http/1.1" });
                    ssl.setSSLParameters(parameters);
                    ssl.startHandshake();
                    assertEquals(transport, ssl.getSession().getProtocol());
                }

                byte[] request = (method + " " + target + " " + version + "\r\n" + (host == null ? "" : "Host: " + host + "\r\n") + "Connection: close\r\n\r\n").getBytes(StandardCharsets.US_ASCII);
                for (int i = 0; i < request.length; i += 7) {
                    socket.getOutputStream().write(request, i, Math.min(7, request.length - i));
                }
                socket.getOutputStream().flush();

                ParsedResponse response = new ParsedResponse();
                HttpParser parser = new HttpParser(response);
                byte[] input = new byte[37];
                int count;
                while ((count = socket.getInputStream().read(input)) >= 0) {
                    ByteBuffer bytes = ByteBuffer.wrap(input, 0, count);
                    while (bytes.hasRemaining()) {
                        int before = bytes.position();
                        parser.parseNext(bytes);
                        assertTrue(bytes.position() > before, "Jetty parser made no progress");
                    }
                }

                parser.atEOF();
                parser.parseNext(ByteBuffer.allocate(0));
                assertTrue(response.complete, "incomplete response");
                return response;
            }
        }

        @Override
        public void close() throws Exception {
            try {
                this.client.stop();
            } finally {
                this.server.stop();
            }
        }
    }

    private static final class ParsedResponse implements HttpParser.ResponseHandler {
        private final ByteArrayOutputStream content = new ByteArrayOutputStream();
        private       int                   status;
        private       String                allow;
        private       boolean               complete;

        private String body() {
            return this.content.toString(StandardCharsets.UTF_8);
        }

        @Override
        public boolean startResponse(HttpVersion version, int status, String reason) {
            this.status = status;
            return false;
        }

        @Override
        public void parsedHeader(HttpField field) {
            if (StringUtils.equalsIgnoreCase("Allow", field.getName())) {
                this.allow = field.getValue();
            }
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
