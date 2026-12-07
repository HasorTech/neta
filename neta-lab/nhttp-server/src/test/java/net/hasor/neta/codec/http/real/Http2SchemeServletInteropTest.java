/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.lang.ref.WeakReference;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.*;
import okhttp3.internal.concurrent.TaskRunner;
import okhttp3.internal.http2.*;
import okhttp3.internal.ws.WebSocketReader;
import okhttp3.internal.ws.WebSocketWriter;
import okio.BufferedSink;
import okio.BufferedSource;
import okio.ByteString;
import okio.Okio;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "transport={0}", quoteTextArguments = false)
@MethodSource("parameters")
public class Http2SchemeServletInteropTest {
    private static ServletInteropTls tls;
    private final  String            transport;

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { "TCP" }, new Object[] { "TLSv1.2" }, new Object[] { "TLSv1.3" });
    }

    public Http2SchemeServletInteropTest(String transport) {
        this.transport = transport;
    }

    @BeforeAll
    public static void trust() throws Exception {
        tls = ServletInteropTls.create();
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeOkHttpSchemesReachServletWithoutProxyOrTransportSubstitution() throws Exception {
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        withGracefulPeer(new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                response.write(request.getScheme() + "\n" + request.isSecure() + "\n" + request.getHeader("x-forwarded-proto") + "\n" + request.getPort());
            }
        }, connection -> {
            for (String scheme : new String[] { "http", "https", "web+demo", "HTTP", "HtTpS", "WEB+Demo" }) {
                for (String proxy : new String[] { null, "", "http", "https", "https, http" }) {
                    List<Header> headers = fields("GET", scheme, "localhost", "/inspect", null);
                    if (proxy != null) {
                        headers.add(new Header("x-forwarded-proto", proxy));
                    }
                    if (!secure && StringUtils.equalsIgnoreCase("https", scheme)) {
                        exchange(connection, headers, "421");
                        continue;
                    }

                    int port = StringUtils.equalsIgnoreCase("http", scheme) ? 80 : StringUtils.equalsIgnoreCase("https", scheme) ? 443 : -1;
                    assertEquals(StringUtils.lowerCase(scheme, Locale.ROOT) + "\n" + secure + "\n" + proxy + "\n" + port, exchange(connection, headers, "200"));
                }
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeOkHttpCustomPathsKeepTheirControlDataAtTheServlet() throws Exception {
        withGracefulPeer(inspector(new AtomicInteger()), connection -> {
            for (String path : new String[] { "", "/opaque:part?x=%2F", "//other.test/path?", "/?next=https://other.test/path" }) {
                assertEquals(expected("web+demo", "GET", path, 8080), exchange(connection, fields("GET", "web+demo", "actual.test:8080", path, null), "200"));
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeOkHttpMalformedCustomPathsResetBeforeApplicationDispatch() throws Exception {
        AtomicInteger accepted = new AtomicInteger();
        withPeer(inspector(accepted), connection -> {
            for (String path : new String[] { "opaque", "opaque:part?query", "https://other.test/path", "?query", "*" }) {
                int before = accepted.get();
                Http2Stream stream = open(connection, fields("GET", "web+demo", "actual.test:8080", path, null));
                StreamResetException failure = assertThrows(StreamResetException.class, stream::takeHeaders, path);
                assertEquals(ErrorCode.PROTOCOL_ERROR, failure.errorCode);
                assertEquals(expected("web+demo", "GET", "/next?x=%2F", 8080), exchange(connection, fields("GET", "web+demo", "actual.test:8080", "/next?x=%2F", null), "200"));
                assertEquals(before + 1, accepted.get(), "invalid request reached servlet");
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeOkHttpCustomAuthorityUserinfoPreservesRawFieldsButNotHostIdentity() throws Exception {
        withPeer(new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                response.write(request.getHost() + "\n" + request.getPort() + "\n" + request.getHeader("host"));
            }
        }, connection -> {
            for (String[] sample : new String[][] { { "user:pass@actual.test:8080", "actual.test", "8080" }, { "user@actual.test", "actual.test", "-1" }, { "user%40name@actual.test", "actual.test", "-1" }, { "@actual.test", "actual.test", "-1" }, { "user@[::1]:8080", "[::1]", "8080" }, { "user@[v1.a:b]:9", "[v1.a:b]", "9" }, { "user@", "null", "-1" }, { "actual.test:8080", "actual.test", "8080" } }) {
                assertEquals(sample[1] + "\n" + sample[2] + "\n" + sample[0], exchange(connection, fields("GET", "web+demo", sample[0], "/inspect", null), "200"));
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeOkHttpEquivalentHostKeepsAuthoritySpelling() throws Exception {
        withPeer(new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                response.write(request.getHeader("host") + "\n" + request.getHeader("x-shared"));
            }
        }, connection -> {
            for (String[] sample : new String[][] { { "http", "actual.test", "ACTUAL.test:080" }, { "HTTPS", "localhost:", "localhost:00443" }, { "http", "%61ctual.test", "ACTUAL.test" }, { "http", "[2001:db8::1]", "[2001:0DB8:0:0:0:0:0:1]:80" }, { "http", "[::ffff:192.0.2.1]", "[0:0:0:0:0:ffff:c000:201]:80" }, { "http", "[vF.a:b]", "[vf.A:B]:80" }, { "http", "actual.test:00099999999999999999999", "actual.test:99999999999999999999" }, { "web+demo", "user:pass@actual.test:09", "ACTUAL.test:9" }, { "web+demo", "actual.test:9", "actual.test" }, { "web+demo", "actual.test", "actual.test:9" } }) {
                List<Header> headers = fields("GET", sample[0], sample[1], "/inspect", null);
                headers.add(new Header("host", sample[2]));
                if (StringUtils.equals(this.transport, "TCP") && StringUtils.equalsIgnoreCase("https", sample[0])) {
                    exchange(connection, headers, "421");
                    continue;
                }

                assertEquals(sample[1] + "\ndictionary-value", exchange(connection, headers, "200"));
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeOkHttpConflictingOrDuplicateHostResetsWithoutDispatchOrDictionaryLoss() throws Exception {
        AtomicInteger accepted = new AtomicInteger();
        withPeer(inspector(accepted), connection -> {
            for (String[] sample : new String[][] { { "https", "actual.test", "other.test" }, { "http", "actual.test", "actual.test:81" }, { "https", "actual.test", "actual.test:80" }, { "http", "actual.test", "" }, { "http", "[::1]", "[::2]" }, { "web+demo", "user@actual.test:9", "actual.test:10" }, { "http", "actual.test", "actual.test", "duplicate" } }) {
                int before = accepted.get();
                List<Header> headers = fields("GET", sample[0], sample[1], "/inspect", null);
                headers.add(new Header("host", sample[2]));
                if (sample.length == 4) {
                    headers.add(new Header("host", sample[2]));
                }
                Http2Stream stream = open(connection, headers);
                StreamResetException failure = assertThrows(StreamResetException.class, stream::takeHeaders, sample[1] + " / " + sample[2]);
                assertEquals(ErrorCode.PROTOCOL_ERROR, failure.errorCode);
                assertEquals(expected("http", "GET", "/next", 8080), exchange(connection, fields("GET", "http", "actual.test:8080", "/next", null), "200"));
                assertEquals(before + 1, accepted.get(), "invalid request reached servlet");
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeOkHttpExtendedConnectKeepsPathSeparateFromAuthority() throws Exception {
        withPeer(inspector(new AtomicInteger()), connection -> {
            for (String scheme : new String[] { "http", "https" }) {
                for (String path : new String[] { "/chat?x=%2F", "/?", "//other.test/path" }) {
                    String host = StringUtils.equals(scheme, "https") ? "localhost" : "actual.test";
                    List<Header> headers = fields("CONNECT", scheme, host + ":8443", path, "connect-udp");
                    if (StringUtils.equals(this.transport, "TCP") && StringUtils.equals(scheme, "https")) {
                        exchange(connection, headers, "421");
                    } else {
                        assertEquals(expected(scheme, "CONNECT", path, host, 8443), exchange(connection, headers, "403"));
                    }
                    assertEquals(expected("http", "GET", "/next", 8080), exchange(connection, fields("GET", "http", "actual.test:8080", "/next", null), "200"));
                }
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void httpsAdmissionUsesTransportNotForwardedHeadersAndPreservesSiblingStreams() throws Exception {
        AtomicInteger accepted = new AtomicInteger();
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        withPeer(inspector(accepted), connection -> {
            for (String scheme : new String[] { "https", "HtTpS" }) {
                for (String forwarded : new String[] { "http", "https" }) {
                    int before = accepted.get();
                    List<Header> headers = fields("GET", scheme, "localhost", "/inspect", null);
                    headers.add(new Header("x-forwarded-proto", forwarded));
                    exchange(connection, headers, secure ? "200" : "421");
                    assertEquals(before + (secure ? 1 : 0), accepted.get(), "misdirected HTTPS must not reach the application");
                    exchange(connection, fields("GET", "http", "localhost", "/next", null), "200");
                    assertEquals(before + (secure ? 2 : 1), accepted.get(), "the same connection remains usable");
                }
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void httpsOriginUsesTheNegotiatedCertificateWithoutClosingSiblingStreams() throws Exception {
        AtomicInteger accepted = new AtomicInteger();
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        withPeer(inspector(accepted), connection -> {
            for (String authority : new String[] { "actual.test", "localhost.actual.test", "127.0.0.2", "[::1]" }) {
                int before = accepted.get();
                List<Header> headers = fields("GET", "https", authority, "/inspect", null);
                headers.add(new Header("forwarded", "host=localhost;proto=https"));
                headers.add(new Header("x-forwarded-host", "localhost"));
                exchange(connection, headers, "421");
                assertEquals(before, accepted.get(), "unauthorized origin reached servlet");
                exchange(connection, fields("CONNECT", "https", authority, "/tunnel", "connect-udp"), "421");
                assertEquals(before, accepted.get(), "extended CONNECT still requires HTTPS origin authorization");
                exchange(connection, fields("GET", secure ? "https" : "http", "localhost", "/next", null), "200");
                assertEquals(before + 1, accepted.get(), "sibling request must still reach servlet");
            }
            if (secure) {
                for (String authority : new String[] { "localhost", "LOCALHOST:443", "%6cocalhost", "127.0.0.1" }) {
                    exchange(connection, fields("GET", "https", authority, "/inspect", null), "200");
                }
            }
            List<Header> connect = new ArrayList<>(List.of(new Header(":method", "CONNECT"), new Header(":authority", "actual.test:443")));
            exchange(connection, connect, "403");
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void websocketOriginAdmissionPreservesValidUpgradesAndSiblingStreams() throws Exception {
        LinkedBlockingQueue<String> opened = new LinkedBlockingQueue<>();
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        withPeer(inspector(new AtomicInteger()), new WebSocketHandler() {
            @Override
            public void onOpen(WebSocketSession session) {
                opened.add(session.getUpgradeRequest().getHost());
            }
        }, connection -> {
            for (String scheme : new String[] { "https", "http" }) {
                for (String authority : new String[] { "actual.test", "localhost" }) {
                    List<Header> headers = fields("CONNECT", scheme, authority, "/socket", "websocket");
                    headers.add(new Header("sec-websocket-version", "13"));
                    headers.add(new Header("x-forwarded-proto", "https"));

                    Http2Stream stream = connection.newStream(headers, true);
                    stream.readTimeout().timeout(5, TimeUnit.SECONDS);
                    connection.flush();
                    boolean rejected = StringUtils.equals(scheme, "https") && (!secure || !StringUtils.equals(authority, "localhost"));
                    try {
                        assertEquals(rejected ? "421" : "200", stream.takeHeaders().get(":status"), scheme + "://" + authority);
                        if (!rejected) {
                            assertEquals(authority, opened.poll(5, TimeUnit.SECONDS));
                        }
                    } finally {
                        stream.close(ErrorCode.CANCEL, null);
                    }
                    exchange(connection, fields("GET", secure ? "https" : "http", "localhost", "/next", null), "200");
                    assertTrue(opened.isEmpty(), "rejected upgrade reached onOpen");
                }
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void websocketApplicationObservesTheOpeningConnectMethod() throws Exception {
        verifyWebSocketRequestMetadata(0);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void websocketApplicationObservesTargetSchemeSeparatelyFromTls() throws Exception {
        verifyWebSocketRequestMetadata(1);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void websocketApplicationDefaultPortFollowsTargetScheme() throws Exception {
        verifyWebSocketRequestMetadata(2);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void websocketApplicationRoutesThePathWithoutItsQuery() throws Exception {
        verifyWebSocketRequestMetadata(3);
    }

    private void verifyWebSocketRequestMetadata(int observation) throws Exception {
        LinkedBlockingQueue<ServletRequest> opened = new LinkedBlockingQueue<>();
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        withPeer(inspector(new AtomicInteger()), new WebSocketHandler() {
            @Override
            public void onOpen(WebSocketSession session) {
                opened.add(session.getUpgradeRequest());
            }
        }, connection -> {
            for (String scheme : secure ? new String[] { "http", "https" } : new String[] { "http" }) {
                String path = observation == 3 ? "/socket?x=%2F" : "/socket";
                List<Header> headers = fields("CONNECT", scheme, "localhost", path, "websocket");
                headers.add(new Header("sec-websocket-version", "13"));
                headers.add(new Header("x-forwarded-proto", StringUtils.equals(scheme, "http") ? "https" : "http"));

                Http2Stream stream = connection.newStream(headers, true);
                stream.readTimeout().timeout(5, TimeUnit.SECONDS);
                connection.flush();
                try {
                    assertEquals("200", stream.takeHeaders().get(":status"));
                    ServletRequest request = opened.poll(5, TimeUnit.SECONDS);
                    assertNotNull(request, "opening request is available to the application");
                    assertEquals("HTTP/2.0", request.getProtocol());
                    assertEquals(secure, request.isSecure());
                    assertEquals("/socket", request.getRequestPath());
                    assertEquals(observation == 3 ? "x=%2F" : null, request.getQueryString());
                    if (observation == 0) {
                        assertEquals("CONNECT", request.getMethod());
                    } else if (observation == 1) {
                        assertEquals(scheme, request.getScheme());
                    } else if (observation == 2) {
                        assertEquals(StringUtils.equals(scheme, "https") ? 443 : 80, request.getPort());
                    }
                } finally {
                    stream.close(ErrorCode.CANCEL, null);
                }
                exchange(connection, fields("GET", secure ? "https" : "http", "localhost", "/next", null), "200");
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void simultaneousWebSocketsKeepMessagesAndResetLifetimesIsolated() throws Exception {
        LinkedBlockingQueue<WebSocketSession> opened = new LinkedBlockingQueue<>();
        LinkedBlockingQueue<WebSocketSession> closed = new LinkedBlockingQueue<>();
        LinkedBlockingQueue<AsyncContext> waiting = new LinkedBlockingQueue<>();
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        withPeer(new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                if (StringUtils.equals("/hold", request.getRequestPath())) {
                    waiting.add(request.startAsync());
                } else {
                    response.write("ordinary");
                }
            }
        }, new WebSocketHandler() {
            @Override
            public void onOpen(WebSocketSession session) {
                opened.add(session);
            }

            @Override
            public void onMessage(WebSocketSession session, String message) {
                try {
                    session.sendText(session.getUpgradeRequest().getHost() + ":" + message);
                } catch (IOException failure) {
                    throw new AssertionError(failure);
                }
            }

            @Override
            public void onClose(WebSocketSession session, int status, String reason) {
                closed.add(session);
            }
        }, connection -> {
            Http2Stream ordinary = open(connection, fields("GET", secure ? "https" : "http", "localhost", "/hold", null));
            AsyncContext held = waiting.poll(5, TimeUnit.SECONDS);
            assertNotNull(held, "ordinary stream is active before either upgrade");
            Http2Stream first = openWebSocket(connection, secure, "localhost");
            WebSocketSession firstSession = opened.poll(5, TimeUnit.SECONDS);
            assertNotNull(firstSession, "first session");
            Http2Stream second = openWebSocket(connection, secure, "127.0.0.1");
            WebSocketSession secondSession = opened.poll(5, TimeUnit.SECONDS);
            assertNotNull(secondSession, "second session");
            assertNotSame(firstSession, secondSession);
            try (WebSocketWire firstWire = new WebSocketWire(first); WebSocketWire secondWire = new WebSocketWire(second)) {
                assertEquals("localhost:first", firstWire.echo("first"));
                assertEquals("127.0.0.1:second", secondWire.echo("second"));
                first.close(ErrorCode.CANCEL, null);

                assertSame(firstSession, closed.poll(5, TimeUnit.SECONDS), "reset closes only its own session");
                assertFalse(firstSession.isOpen(), "reset session remains open");
                assertThrows(IOException.class, () -> firstSession.sendText("late"));
                assertTrue(secondSession.isOpen());
                assertEquals("127.0.0.1:still-open", secondWire.echo("still-open"));
                held.getResponse().write("held ordinary response");
                held.complete();
                assertEquals("200", ordinary.takeHeaders().get(":status"));
                try (BufferedSource body = Okio.buffer(ordinary.getSource())) {
                    assertEquals("held ordinary response", body.readUtf8());
                }
                exchange(connection, fields("GET", secure ? "https" : "http", "localhost", "/next", null), "200");

                assertTrue(closed.isEmpty(), "no sibling close callback");
                assertTrue(opened.isEmpty(), "no duplicate handshake callback");
            } finally {
                held.complete();
                first.close(ErrorCode.CANCEL, null);
                second.close(ErrorCode.CANCEL, null);
            }
        });
    }

    private static Http2Stream openWebSocket(Http2Connection connection, boolean secure, String authority) throws IOException {
        List<Header> headers = fields("CONNECT", secure ? "https" : "http", authority, "/socket", "websocket");
        headers.add(new Header("sec-websocket-version", "13"));

        Http2Stream stream = connection.newStream(headers, true);
        stream.readTimeout().timeout(5, TimeUnit.SECONDS);
        stream.writeTimeout().timeout(5, TimeUnit.SECONDS);
        connection.flush();
        assertEquals("200", stream.takeHeaders().get(":status"));
        return stream;
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void websocketPeerCloseAndObserverErrorsPreserveSiblingStreams() throws Exception {
        verifyWebSocketCloseIsolation("peer");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void websocketServerInitiatedClosePreservesSiblingStreams() throws Exception {
        verifyWebSocketCloseIsolation("local");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void websocketEmptyCloseReportsNoStatusWithoutSendingReservedCode() throws Exception {
        verifyWebSocketCloseIsolation("empty");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void websocketRejectedCloseEncodingResetsOnlyItsOwnStream() throws Exception {
        verifyWebSocketCloseIsolation("invalid");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void externalClosePreservesPreviouslyAcceptedWebSocketMessage() throws Exception {
        LinkedBlockingQueue<WebSocketSession> opened = new LinkedBlockingQueue<>();
        CountDownLatch queued = new CountDownLatch(1);
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        withPeer(inspector(new AtomicInteger()), new WebSocketHandler() {
            @Override
            public void onOpen(WebSocketSession session) {
                opened.add(session);
            }

            @Override
            public void onMessage(WebSocketSession session, String message) {
                try {
                    session.sendText(message);
                    queued.countDown();
                } catch (IOException failure) {
                    throw new AssertionError(failure);
                }
            }
        }, connection -> {
            Http2Stream first = openWebSocket(connection, secure, "localhost");
            WebSocketSession session = opened.poll(5, TimeUnit.SECONDS);
            assertNotNull(session);
            try (WebSocketWire wire = new WebSocketWire(first)) {
                try (WebSocketTaskGate gate = new WebSocketTaskGate(session)) {
                    wire.writer.writeMessageFrame(1, ByteString.encodeUtf8("before-close"));
                    wire.sink.flush();

                    assertTrue(queued.await(3, TimeUnit.SECONDS));
                    session.close(1000, "done");
                }
                wire.reader.processNextFrame();
                assertEquals("before-close", wire.message, "accepted message must precede CLOSE");
                wire.receiveCloseAndReply(1000);
                assertEquals(-1, first.getSource().read(new okio.Buffer(), 1));
                exchange(connection, fields("GET", secure ? "https" : "http", "localhost", "/next", null), "200");
            } finally {
                first.close(ErrorCode.CANCEL, null);
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void peerClosePreservesReplyWithQueuedApplicationOutput() throws Exception {
        verifyQueuedPeerClose(65535);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void peerClosePreservesZeroWindowReplyWithQueuedApplicationOutput() throws Exception {
        verifyQueuedPeerClose(0);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void peerClosePreservesPartialWindowReplyWithQueuedApplicationOutput() throws Exception {
        verifyQueuedPeerClose(1);
    }

    private void verifyQueuedPeerClose(int window) throws Exception {
        LinkedBlockingQueue<WebSocketSession> opened = new LinkedBlockingQueue<>();
        CountDownLatch queued = new CountDownLatch(1), closing = new CountDownLatch(1);
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        withPeer(inspector(new AtomicInteger()), new WebSocketHandler() {
            @Override
            public void onOpen(WebSocketSession session) {
                opened.add(session);
            }

            @Override
            public void onMessage(WebSocketSession session, String message) {
                try {
                    session.sendText(message);
                    queued.countDown();
                } catch (IOException failure) {
                    throw new AssertionError(failure);
                }
            }

            @Override
            public void onClose(WebSocketSession session, int code, String reason) {
                closing.countDown();
            }
        }, connection -> {
            Http2Stream first = openWebSocket(connection, secure, "localhost");
            WebSocketSession session = opened.poll(5, TimeUnit.SECONDS);
            Http2Stream second = openWebSocket(connection, secure, "localhost");
            WebSocketSession sibling = opened.poll(5, TimeUnit.SECONDS);
            assertNotNull(session);
            assertNotNull(sibling);
            ExecutorService readers = Executors.newSingleThreadExecutor();
            try (WebSocketWire wire = new WebSocketWire(first); WebSocketWire other = new WebSocketWire(second)) {
                advertiseReceiveWindow(connection, window);
                awaitPing(connection, readers);
                try (WebSocketTaskGate gate = new WebSocketTaskGate(session)) {
                    wire.writer.writeMessageFrame(1, ByteString.encodeUtf8("queued-before-peer-close"));
                    wire.sink.flush();

                    assertTrue(queued.await(3, TimeUnit.SECONDS));
                    wire.writer.writeClose(1000, ByteString.encodeUtf8("peer finished"));
                    assertTrue(closing.await(3, TimeUnit.SECONDS));
                    awaitPing(connection, readers);
                }
                WebSocketTaskGate.awaitQueuedTasks(session);
                advertiseReceiveWindow(connection, 65535);
                awaitPing(connection, readers);
                wire.reader.processNextFrame();

                assertNull(wire.message, "queued application data must not follow peer CLOSE");
                assertEquals(Integer.valueOf(1000), wire.closeCode);
                assertEquals(-1, first.getSource().read(new okio.Buffer(), 1), "close reply must not be canceled by discarded application output");
                wire.sink.close();

                assertTrue(sibling.isOpen());
                assertEquals("sibling", other.echo("sibling"));
                exchange(connection, fields("GET", secure ? "https" : "http", "localhost", "/next", null), "200");
            } finally {
                first.close(ErrorCode.CANCEL, null);
                second.close(ErrorCode.CANCEL, null);
                readers.shutdownNow();
                assertTrue(readers.awaitTermination(3, TimeUnit.SECONDS));
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void peerClosedStreamUnregistersWithoutWatchdogProgress() throws Exception {
        verifyWebSocketCloseIsolation("peer", true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void locallyClosedStreamUnregistersWithoutWatchdogProgress() throws Exception {
        verifyWebSocketCloseIsolation("local", true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void resetStreamUnregistersWithoutWatchdogProgress() throws Exception {
        verifyWebSocketCloseIsolation("invalid", true);
    }

    private void verifyWebSocketCloseIsolation(String mode) throws Exception {
        verifyWebSocketCloseIsolation(mode, false);
    }

    private void verifyWebSocketCloseIsolation(String mode, boolean verifyRegistry) throws Exception {
        boolean local = StringUtils.equals(mode, "local"), empty = StringUtils.equals(mode, "empty"), invalid = StringUtils.equals(mode, "invalid");
        LinkedBlockingQueue<WebSocketSession> opened = new LinkedBlockingQueue<>();
        LinkedBlockingQueue<WebSocketSession> closed = new LinkedBlockingQueue<>();
        LinkedBlockingQueue<Integer> codes = new LinkedBlockingQueue<>();
        LinkedBlockingQueue<Boolean> wasOpen = new LinkedBlockingQueue<>();
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        withBoundPeer(inspector(new AtomicInteger()), new WebSocketHandler() {
            @Override
            public void onOpen(WebSocketSession session) {
                opened.add(session);
            }

            @Override
            public void onMessage(WebSocketSession session, String message) {
                try {
                    session.sendText(message);
                } catch (IOException failure) {
                    throw new AssertionError(failure);
                }
            }

            @Override
            public void onClose(WebSocketSession session, int code, String reason) {
                wasOpen.add(session.isOpen());
                codes.add(code);
                closed.add(session);
                throw new AssertionError("close observer error");
            }

            @Override
            public void onError(WebSocketSession session, Throwable failure) {
                throw new AssertionError("error observer error");
            }
        }, server -> {
        }, (connection, listener) -> {
            try (ServerWatchdogGate watchdog = verifyRegistry ? new ServerWatchdogGate(listener) : null) {
                Http2Stream first = openWebSocket(connection, secure, "localhost");
                WebSocketSession firstSession = opened.poll(5, TimeUnit.SECONDS);
                assertNotNull(firstSession);
                Http2Stream second = openWebSocket(connection, secure, "localhost");
                WebSocketSession secondSession = opened.poll(5, TimeUnit.SECONDS);
                assertNotNull(secondSession);
                WeakReference<WebSocketSession> firstRef = new WeakReference<>(firstSession);
                try (WebSocketWire firstWire = new WebSocketWire(first); WebSocketWire secondWire = new WebSocketWire(second)) {
                    if (invalid) {
                        firstSession.close(1006, "reserved wire code");
                        assertThrows(StreamResetException.class, firstWire.reader::processNextFrame);
                    } else if (local) {
                        firstSession.close(1001, "server finished");
                        firstWire.receiveCloseAndReply(1001, () -> assertTrue(closed.isEmpty(), "stream closed before the peer acknowledged CLOSE"));
                    } else {
                        firstWire.sendCloseAndReadReply(empty ? 0 : 1000);
                    }
                    if (!invalid) {
                        assertEquals(-1, first.getSource().read(new okio.Buffer(), 1), "completed WebSocket handshake must end the HTTP/2 stream normally");
                    }

                    assertSame(firstSession, closed.poll(5, TimeUnit.SECONDS));
                    assertEquals(Integer.valueOf(invalid ? 1006 : empty ? 1005 : local ? 1001 : 1000), codes.poll(5, TimeUnit.SECONDS));
                    assertEquals(Boolean.FALSE, wasOpen.poll(5, TimeUnit.SECONDS));
                    assertTrue(secondSession.isOpen(), "other WebSocket is still open");
                    assertEquals("still usable", secondWire.echo("still usable"));
                    exchange(connection, fields("GET", secure ? "https" : "http", "localhost", "/next", null), "200");
                    assertTrue(closed.isEmpty(), "no duplicate or sibling close notification");
                    if (watchdog != null) {
                        connection.writePingAndAwaitPong();

                        // Keep the sibling active while dropping the test's reference to the closed session.
                        firstSession = null;
                        watchdog.awaitReleased(firstRef);
                        assertTrue(secondSession.isOpen());
                    }
                } finally {
                    first.close(ErrorCode.CANCEL, null);
                    second.close(ErrorCode.CANCEL, null);
                }
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void abruptConnectionLossNotifiesBothWebSocketSessionsDespiteObserverErrors() throws Exception {
        LinkedBlockingQueue<WebSocketSession> opened = new LinkedBlockingQueue<>();
        LinkedBlockingQueue<WebSocketSession> closed = new LinkedBlockingQueue<>();
        LinkedBlockingQueue<Integer> codes = new LinkedBlockingQueue<>();
        LinkedBlockingQueue<Boolean> states = new LinkedBlockingQueue<>();
        AtomicInteger callbacks = new AtomicInteger();
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        withPeer(inspector(new AtomicInteger()), new WebSocketHandler() {
            @Override
            public void onOpen(WebSocketSession session) {
                opened.add(session);
            }

            @Override
            public void onClose(WebSocketSession session, int code, String reason) {
                callbacks.incrementAndGet();
                states.add(session.isOpen());
                codes.add(code);
                closed.add(session);
                throw new AssertionError("close observer error");
            }

            @Override
            public void onError(WebSocketSession session, Throwable failure) {
                throw new AssertionError("error observer error");
            }
        }, connection -> {
            openWebSocket(connection, secure, "localhost");
            WebSocketSession first = opened.poll(5, TimeUnit.SECONDS);
            openWebSocket(connection, secure, "localhost");
            WebSocketSession second = opened.poll(5, TimeUnit.SECONDS);
            assertNotNull(first);
            assertNotNull(second);
            connection.getSocket$okhttp().close();
            WebSocketSession one = closed.poll(5, TimeUnit.SECONDS), two = closed.poll(5, TimeUnit.SECONDS);
            assertTrue(one == first || one == second);
            assertTrue(two == first || two == second);
            assertNotSame(one, two);
            assertEquals(Integer.valueOf(1006), codes.poll(5, TimeUnit.SECONDS));
            assertEquals(Integer.valueOf(1006), codes.poll(5, TimeUnit.SECONDS));
            assertEquals(Boolean.FALSE, states.poll(5, TimeUnit.SECONDS));
            assertEquals(Boolean.FALSE, states.poll(5, TimeUnit.SECONDS));
        });
        assertEquals(2, callbacks.get());
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void flowBlockedServerCloseWaitsForDataCreditBeforeEndStream() throws Exception {
        verifyFlowBlockedClose(false, false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void flowBlockedPeerCloseReplyPreservesPingAndSiblingProgress() throws Exception {
        verifyFlowBlockedClose(true, false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void resetWhileCloseIsFlowBlockedPreservesOtherStreams() throws Exception {
        verifyFlowBlockedClose(false, true);
    }

    private void verifyFlowBlockedClose(boolean peer, boolean cancel) throws Exception {
        LinkedBlockingQueue<WebSocketSession> opened = new LinkedBlockingQueue<>();
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        withPeer(inspector(new AtomicInteger()), new WebSocketHandler() {
            @Override
            public void onOpen(WebSocketSession session) {
                opened.add(session);
            }

            @Override
            public void onMessage(WebSocketSession session, String message) {
                try {
                    session.sendText(message);
                } catch (IOException failure) {
                    throw new AssertionError(failure);
                }
            }
        }, connection -> {
            Http2Stream first = openWebSocket(connection, secure, "localhost");
            WebSocketSession firstSession = opened.poll(5, TimeUnit.SECONDS);
            Http2Stream second = openWebSocket(connection, secure, "localhost");
            WebSocketSession secondSession = opened.poll(5, TimeUnit.SECONDS);
            assertNotNull(firstSession);
            assertNotNull(secondSession);
            ExecutorService readers = Executors.newFixedThreadPool(2);
            try (WebSocketWire firstWire = new WebSocketWire(first); WebSocketWire secondWire = new WebSocketWire(second)) {
                advertiseReceiveWindow(connection, 0);
                awaitPing(connection, readers);
                if (peer) {
                    firstWire.writer.writeClose(1000, ByteString.encodeUtf8("blocked"));
                } else {
                    firstSession.close(1000, "blocked");
                }
                CountDownLatch reading = new CountDownLatch(1);
                Future<Integer> completion = readers.submit(() -> {
                    reading.countDown();
                    firstWire.reader.processNextFrame();
                    if (!peer) {
                        firstWire.writer.writeClose(1000, ByteString.encodeUtf8("reply"));
                    }
                    firstWire.sink.close();
                    assertEquals(-1, first.getSource().read(new okio.Buffer(), 1), "flow-blocked CLOSE must finish normally");
                    return firstWire.closeCode;
                });

                assertTrue(reading.await(5, TimeUnit.SECONDS));
                assertThrows(TimeoutException.class, () -> completion.get(150, TimeUnit.MILLISECONDS), "zero credit must not expose EOF before CLOSE");
                awaitPing(connection, readers);
                connection.getWriter().windowUpdate(second.getId(), 64);
                connection.flush();
                assertEquals("sibling", secondWire.echo("sibling"));
                if (cancel) {
                    first.close(ErrorCode.CANCEL, null);
                    ExecutionException failure = assertThrows(ExecutionException.class, () -> completion.get(5, TimeUnit.SECONDS));
                    assertInstanceOf(StreamResetException.class, failure.getCause(), failure.getCause().toString());
                } else {
                    connection.getWriter().windowUpdate(first.getId(), 1);
                    connection.flush();
                    awaitPing(connection, readers);
                    assertThrows(TimeoutException.class, () -> completion.get(150, TimeUnit.MILLISECONDS), "one byte cannot complete the CLOSE frame");
                    synchronized (first) {
                        assertEquals(1, first.getReadBytesTotal(), "the peer must not automatically replenish manually granted credit");
                    }
                    connection.getWriter().windowUpdate(first.getId(), 64);
                    connection.flush();
                    assertEquals(Integer.valueOf(1000), completion.get(5, TimeUnit.SECONDS));
                }
                assertTrue(secondSession.isOpen());
                advertiseReceiveWindow(connection, 65535);
                awaitPing(connection, readers);
                assertEquals("still open", secondWire.echo("still open"));
                exchange(connection, fields("GET", secure ? "https" : "http", "localhost", "/next", null), "200");
            } finally {
                first.close(ErrorCode.CANCEL, null);
                second.close(ErrorCode.CANCEL, null);
                readers.shutdownNow();
                assertTrue(readers.awaitTermination(5, TimeUnit.SECONDS), "peer reader tasks terminate");
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void websocketPongPreservesPingPayloadAndStreamIsolation() throws Exception {
        LinkedBlockingQueue<WebSocketSession> opened = new LinkedBlockingQueue<>();
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        withPeer(inspector(new AtomicInteger()), new WebSocketHandler() {
            @Override
            public void onOpen(WebSocketSession session) {
                opened.add(session);
            }

            @Override
            public void onMessage(WebSocketSession session, String message) {
                try {
                    session.sendText(message);
                } catch (IOException failure) {
                    throw new AssertionError(failure);
                }
            }
        }, connection -> {
            Http2Stream first = openWebSocket(connection, secure, "localhost");
            Http2Stream second = openWebSocket(connection, secure, "localhost");
            assertNotNull(opened.poll(5, TimeUnit.SECONDS));
            assertNotNull(opened.poll(5, TimeUnit.SECONDS));
            try (WebSocketWire a = new WebSocketWire(first); WebSocketWire b = new WebSocketWire(second)) {
                for (int length : new int[] { 0, 1, 125 }) {
                    byte[] bytes = new byte[length];
                    for (int i = 0; i < length; i++)
                        bytes[i] = (byte) (i * 67 + 255);
                    ByteString payload = ByteString.of(bytes);
                    a.writer.writePing(payload);
                    b.writer.writePing(ByteString.encodeUtf8("other stream"));
                    a.reader.processNextFrame();
                    b.reader.processNextFrame();

                    assertEquals(payload, a.pong, "PONG payload length=" + length);
                    assertEquals(ByteString.encodeUtf8("other stream"), b.pong);
                    a.writer.writePong(payload);
                    assertEquals("after pong", a.echo("after pong"));
                }
                exchange(connection, fields("GET", secure ? "https" : "http", "localhost", "/next", null), "200");
            } finally {
                first.close(ErrorCode.CANCEL, null);
                second.close(ErrorCode.CANCEL, null);
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void websocketPongWaitsForCreditWithoutBlockingSiblingStreams() throws Exception {
        verifyFlowBlockedPong(false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void websocketPongCanceledWhileFlowBlockedPreservesSiblingStreams() throws Exception {
        verifyFlowBlockedPong(true);
    }

    private void verifyFlowBlockedPong(boolean cancel) throws Exception {
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        withPeer(inspector(new AtomicInteger()), new WebSocketHandler() {
            @Override
            public void onMessage(WebSocketSession session, String message) {
                try {
                    session.sendText(message);
                } catch (IOException failure) {
                    throw new AssertionError(failure);
                }
            }
        }, connection -> {
            Http2Stream first = openWebSocket(connection, secure, "localhost");
            Http2Stream second = openWebSocket(connection, secure, "localhost");
            ExecutorService readers = Executors.newFixedThreadPool(2);

            try (WebSocketWire a = new WebSocketWire(first); WebSocketWire b = new WebSocketWire(second)) {
                advertiseReceiveWindow(connection, 0);
                awaitPing(connection, readers);
                byte[] bytes = new byte[125];
                for (int i = 0; i < bytes.length; i++)
                    bytes[i] = (byte) (i * 67 + 255);
                ByteString payload = ByteString.of(bytes);
                a.writer.writePing(payload);
                CountDownLatch reading = new CountDownLatch(1);
                Future<ByteString> reply = readers.submit(() -> {
                    reading.countDown();
                    a.reader.processNextFrame();
                    return a.pong;
                });

                assertTrue(reading.await(5, TimeUnit.SECONDS));
                assertThrows(TimeoutException.class, () -> reply.get(150, TimeUnit.MILLISECONDS));
                awaitPing(connection, readers);
                connection.getWriter().windowUpdate(second.getId(), 64);
                connection.flush();
                assertEquals("sibling", b.echo("sibling"));
                if (cancel) {
                    first.close(ErrorCode.CANCEL, null);
                    ExecutionException failure = assertThrows(ExecutionException.class, () -> reply.get(5, TimeUnit.SECONDS));
                    assertInstanceOf(StreamResetException.class, failure.getCause(), failure.getCause().toString());
                } else {
                    connection.getWriter().windowUpdate(first.getId(), 1);
                    connection.flush();
                    awaitPing(connection, readers);
                    assertThrows(TimeoutException.class, () -> reply.get(150, TimeUnit.MILLISECONDS));
                    connection.getWriter().windowUpdate(first.getId(), 128);
                    connection.flush();
                    assertEquals(payload, reply.get(5, TimeUnit.SECONDS));
                }
                advertiseReceiveWindow(connection, 65535);
                awaitPing(connection, readers);
                assertEquals("still open", b.echo("still open"));
                exchange(connection, fields("GET", secure ? "https" : "http", "localhost", "/next", null), "200");
            } finally {
                first.close(ErrorCode.CANCEL, null);
                second.close(ErrorCode.CANCEL, null);
                readers.shutdownNow();
                assertTrue(readers.awaitTermination(5, TimeUnit.SECONDS));
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void websocketTextFragmentsWaitForCompletionWhilePingProgresses() throws Exception {
        verifyWebSocketFragments(false, true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void websocketBinaryFragmentsWaitForCompletionWhilePingProgresses() throws Exception {
        verifyWebSocketFragments(true, true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void websocketUtf8CodePointAcrossFramesRemainsIntact() throws Exception {
        verifyWebSocketFragments(false, false);
    }

    private void verifyWebSocketFragments(boolean binary, boolean checkIncomplete) throws Exception {
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        AtomicInteger deliveries = new AtomicInteger();
        withPeer(inspector(new AtomicInteger()), new WebSocketHandler() {
            @Override
            public void onMessage(WebSocketSession session, String message) {
                deliveries.incrementAndGet();
                try {
                    session.sendText(message);
                } catch (IOException failure) {
                    throw new AssertionError(failure);
                }
            }

            @Override
            public void onMessage(WebSocketSession session, byte[] message) {
                deliveries.incrementAndGet();
                try {
                    session.sendBinary(message);
                } catch (IOException failure) {
                    throw new AssertionError(failure);
                }
            }
        }, connection -> {
            Http2Stream stream = openWebSocket(connection, secure, "localhost");
            try (WebSocketWire wire = new WebSocketWire(stream)) {
                ByteString payload = binary ? ByteString.of((byte) 0, (byte) 255, (byte) 42) : ByteString.encodeUtf8("\u4f60\ud83d\ude80");
                wire.fragment(binary ? 2 : 1, false, payload.substring(0, 1));
                if (checkIncomplete) {
                    wire.writer.writePing(ByteString.encodeUtf8("fragment barrier"));
                    wire.reader.processNextFrame();

                    assertEquals(0, deliveries.get(), "incomplete message was dispatched");
                    assertEquals(ByteString.encodeUtf8("fragment barrier"), wire.pong);
                    exchange(connection, fields("GET", secure ? "https" : "http", "localhost", "/next", null), "200");
                }
                wire.fragment(0, true, payload.substring(1));
                wire.reader.processNextFrame();
                if (binary) {
                    assertEquals(payload, wire.binaryMessage);
                } else {
                    assertEquals(payload.utf8(), wire.message, "UTF-8 must be decoded as a complete logical message");
                }

                assertEquals(1, deliveries.get());
                assertEquals("next message", wire.echo("next message"));
            } finally {
                stream.close(ErrorCode.CANCEL, null);
            }
        });
    }

    private static void awaitPing(Http2Connection connection, ExecutorService readers) throws Exception {
        readers.submit(() -> {
            connection.writePingAndAwaitPong();
            return null;
        }).get(5, TimeUnit.SECONDS);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void websocketCloseTimeoutIsStreamLocal() throws Exception {
        verifyCloseTimeout(false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void flowBlockedWebsocketCloseAlsoExpires() throws Exception {
        verifyCloseTimeout(true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void flowBlockedPeerCloseReplyAlsoExpires() throws Exception {
        verifyCloseTimeout(true, true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void blockedTimeoutListenerDoesNotDelayWebSocketCloseDeadline() throws Exception {
        verifyCloseTimeout(false, false, true, true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void returningTimeoutListenerAllowsWebSocketCloseDeadline() throws Exception {
        verifyCloseTimeout(false, false, true, false);
    }

    private void verifyCloseTimeout(boolean blocked) throws Exception {
        verifyCloseTimeout(blocked, false);
    }

    private void verifyCloseTimeout(boolean blocked, boolean peerClose) throws Exception {
        verifyCloseTimeout(blocked, peerClose, false, false);
    }

    private void verifyCloseTimeout(boolean blocked, boolean peerClose, boolean heldTimeout, boolean blockingListener) throws Exception {
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        LinkedBlockingQueue<WebSocketSession> opened = new LinkedBlockingQueue<>();
        LinkedBlockingQueue<WebSocketSession> closed = new LinkedBlockingQueue<>();
        LinkedBlockingQueue<Integer> codes = new LinkedBlockingQueue<>();
        TimeoutListenerGate gate = heldTimeout ? new TimeoutListenerGate() : null;
        withPeer(inspector(new AtomicInteger()), new WebSocketHandler() {
            @Override
            public void onOpen(WebSocketSession session) {
                opened.add(session);
            }

            @Override
            public void onMessage(WebSocketSession session, String message) {
                try {
                    session.sendText(message);
                } catch (IOException failure) {
                    throw new AssertionError(failure);
                }
            }

            @Override
            public void onClose(WebSocketSession session, int code, String reason) {
                assertFalse(session.isOpen());
                codes.add(code);
                closed.add(session);
            }
        }, server -> {
            server.webSocketCloseTimeout(500);
            if (gate != null) {
                server.addServlet("/held", new HttpServlet() {
                    @Override
                    protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                        response.write("released");
                        AsyncContext owner = request.startAsync();
                        owner.setTimeout(100);
                        owner.addListener(gate);
                    }
                });
            }
        }, connection -> {
            Http2Stream first = openWebSocket(connection, secure, "localhost");
            WebSocketSession session = opened.poll(5, TimeUnit.SECONDS);
            assertNotNull(session);
            Http2Stream second = openWebSocket(connection, secure, "localhost");
            WebSocketSession sibling = opened.poll(5, TimeUnit.SECONDS);
            assertNotNull(sibling);
            ExecutorService readers = Executors.newSingleThreadExecutor();
            Http2Stream held = null;

            try (WebSocketWire a = new WebSocketWire(first); WebSocketWire b = new WebSocketWire(second)) {
                if (gate != null) {
                    if (!blockingListener) {
                        gate.close();
                    }
                    held = open(connection, fields("GET", secure ? "https" : "http", "localhost", "/held", null));
                    gate.awaitEntered();
                }
                if (blocked) {
                    advertiseReceiveWindow(connection, 0);
                    awaitPing(connection, readers);
                }
                if (peerClose) {
                    a.writer.writeClose(1000, ByteString.encodeUtf8("peer close"));
                    a.sink.flush();
                } else {
                    session.close(1001, "deadline");
                }
                if (!blocked) {
                    a.reader.processNextFrame();
                    assertEquals(Integer.valueOf(1001), a.closeCode);
                }

                assertSame(session, closed.poll(5, TimeUnit.SECONDS));
                assertEquals(Integer.valueOf(peerClose ? 1000 : 1006), codes.poll(5, TimeUnit.SECONDS));
                assertEquals(ErrorCode.CANCEL, assertThrows(StreamResetException.class, () -> first.getSource().read(new okio.Buffer(), 1)).errorCode);
                assertTrue(sibling.isOpen());
                if (blocked) {
                    advertiseReceiveWindow(connection, 65535);
                    awaitPing(connection, readers);
                }
                assertEquals("alive", b.echo("alive"));
                exchange(connection, fields("GET", secure ? "https" : "http", "localhost", "/next", null), "200");
                assertTrue(closed.isEmpty());
                if (gate != null) {
                    if (blockingListener) {
                        gate.assertHeld();
                    }
                    gate.close();
                    assertEquals("200", held.takeHeaders().get(":status"));
                    try (BufferedSource body = Okio.buffer(held.getSource())) {
                        assertEquals("released", body.readUtf8());
                    }
                }
            } finally {
                if (gate != null) {
                    gate.close();
                }
                if (held != null) {
                    held.close(ErrorCode.CANCEL, null);
                }
                first.close(ErrorCode.CANCEL, null);
                second.close(ErrorCode.CANCEL, null);
                readers.shutdownNow();
                assertTrue(readers.awaitTermination(5, TimeUnit.SECONDS));
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void websocketMessageLimitIsStreamLocal() throws Exception {
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        AtomicInteger messages = new AtomicInteger();
        withPeer(inspector(new AtomicInteger()), new WebSocketHandler() {
            @Override
            public void onMessage(WebSocketSession session, String message) {
                messages.incrementAndGet();
                try {
                    session.sendText(message);
                } catch (IOException failure) {
                    throw new AssertionError(failure);
                }
            }
        }, server -> server.maxWebSocketMessageLength(4), connection -> {
            Http2Stream first = openWebSocket(connection, secure, "localhost");
            Http2Stream second = openWebSocket(connection, secure, "localhost");

            try (WebSocketWire a = new WebSocketWire(first); WebSocketWire b = new WebSocketWire(second)) {
                assertEquals("1234", a.echo("1234"));
                a.fragment(1, false, ByteString.encodeUtf8("123"));
                a.fragment(0, true, ByteString.encodeUtf8("45"));
                a.reader.processNextFrame();

                assertEquals(Integer.valueOf(1009), a.closeCode);
                assertEquals(1, messages.get());
                assertEquals("safe", b.echo("safe"));
                assertEquals(2, messages.get());
                exchange(connection, fields("GET", secure ? "https" : "http", "localhost", "/next", null), "200");
            } finally {
                first.close(ErrorCode.CANCEL, null);
                second.close(ErrorCode.CANCEL, null);
            }
        });
    }

    private static final class WebSocketWire implements WebSocketReader.FrameCallback, AutoCloseable {
        private final BufferedSink    sink;
        private final WebSocketWriter writer;
        private final WebSocketReader reader;
        private       String          message;
        private       Integer         closeCode;
        private       ByteString      pong;
        private       ByteString      binaryMessage;

        private WebSocketWire(Http2Stream stream) {
            this.sink = Okio.buffer(stream.getSink());
            this.writer = new WebSocketWriter(true, this.sink, new Random(7), false, false, 0);
            this.reader = new WebSocketReader(true, Okio.buffer(stream.getSource()), this, false, false);
        }

        private String echo(String message) throws IOException {
            this.message = null;
            this.writer.writeMessageFrame(1, ByteString.encodeUtf8(message));
            this.sink.flush();
            this.reader.processNextFrame();
            return this.message;
        }

        private void fragment(int opcode, boolean last, ByteString content) throws IOException {
            // Raw fragment boundaries unavailable in OkHttp's message writer; OkHttp still parses all replies.
            assertTrue(content.size() <= 125);
            byte[] key = new byte[] { 11, 42, 67, 97 };
            this.sink.writeByte((last ? 128 : 0) | opcode).writeByte(128 | content.size()).write(key);
            for (int i = 0; i < content.size(); i++)
                this.sink.writeByte(content.getByte(i) ^ key[i % 4]);
            this.sink.flush();
        }

        private void sendCloseAndReadReply(int code) throws IOException {
            this.writer.writeClose(code, code == 0 ? null : ByteString.encodeUtf8("peer finished"));
            this.sink.flush();
            this.reader.processNextFrame();
            assertEquals(Integer.valueOf(code == 0 ? 1005 : code), this.closeCode);
            this.sink.close();
        }

        private void receiveCloseAndReply(int code) throws IOException {
            receiveCloseAndReply(code, () -> {
            });
        }

        private void receiveCloseAndReply(int code, Runnable beforeReply) throws IOException {
            this.reader.processNextFrame();
            assertEquals(Integer.valueOf(code), this.closeCode);
            beforeReply.run();
            this.writer.writeClose(code, ByteString.encodeUtf8("peer reply"));
            this.sink.close();
        }

        @Override
        public void onReadMessage(String message) {
            this.message = message;
        }

        @Override
        public void onReadMessage(ByteString message) {
            this.binaryMessage = message;
        }

        @Override
        public void onReadPing(ByteString payload) {
            fail("unexpected ping");
        }

        @Override
        public void onReadPong(ByteString payload) {
            this.pong = payload;
        }

        @Override
        public void onReadClose(int code, String reason) {
            this.closeCode = code;
        }

        @Override
        public void close() throws IOException {
            try {
                this.writer.close();
            } finally {
                this.reader.close();
            }
        }
    }

    private HttpServlet inspector(AtomicInteger accepted) {
        return new HttpServlet() {
            @Override
            public void service(ServletRequest request, ServletResponse response) throws IOException {
                accepted.incrementAndGet();
                if (StringUtils.equals(request.getMethod(), "CONNECT")) {
                    response.setStatus(403);
                }
                response.write(request.getScheme() + "\n" + request.isSecure() + "\n" + request.getMethod() + "\n" + request.getRequestURI() + "\n" + request.getRequestPath() + "\n" + request.getQueryString() + "\n" + request.getHost() + "\n" + request.getPort());
            }
        };
    }

    private String expected(String scheme, String method, String target, int port) {
        return expected(scheme, method, target, "actual.test", port);
    }

    private String expected(String scheme, String method, String target, String host, int port) {
        int query = target.indexOf('?');
        return scheme + "\n" + !StringUtils.equals(this.transport, "TCP") + "\n" + method + "\n" + target + "\n" + (query < 0 ? target : target.substring(0, query)) + "\n" + (query < 0 ? null : target.substring(query + 1)) + "\n" + host + "\n" + port;
    }

    private static void advertiseReceiveWindow(Http2Connection connection, int window) throws IOException {
        // Control wire credit independently of OkHttp's buffer/automatic-ACK threshold.
        // A zero local threshold both replenishes each byte and attempts zero-increment updates on empty DATA.
        connection.getWriter().settings(new Settings().set(7, window));
        connection.flush();
    }

    private static List<Header> fields(String method, String scheme, String authority, String path, String protocol) {
        List<Header> headers = new ArrayList<>(List.of(new Header(":method", method), new Header(":scheme", scheme), new Header(":authority", authority), new Header(":path", path)));
        if (protocol != null) {
            headers.add(new Header(":protocol", protocol));
        }
        headers.add(new Header("x-shared", "dictionary-value"));
        return headers;
    }

    private static Http2Stream open(Http2Connection connection, List<Header> headers) throws IOException {
        Http2Stream stream = connection.newStream(headers, false);
        stream.readTimeout().timeout(5, TimeUnit.SECONDS);
        connection.flush();
        return stream;
    }

    private static String exchange(Http2Connection connection, List<Header> headers, String status) throws IOException {
        Http2Stream stream = open(connection, headers);
        assertEquals(status, stream.takeHeaders().get(":status"));
        try (BufferedSource body = Okio.buffer(stream.getSource())) {
            return body.readUtf8();
        }
    }

    private interface Exchange {
        void run(Http2Connection connection) throws Exception;
    }

    private interface BoundExchange {
        void run(Http2Connection connection, NetListen listener) throws Exception;
    }

    private void withPeer(HttpServlet servlet, Exchange exchange) throws Exception {
        withPeer(servlet, null, exchange);
    }

    private void withPeer(HttpServlet servlet, WebSocketHandler websocket, Exchange exchange) throws Exception {
        withPeer(servlet, websocket, server -> {
        }, exchange);
    }

    private void withPeer(HttpServlet servlet, WebSocketHandler websocket, java.util.function.Consumer<NetaHttpServer> configure, Exchange exchange) throws Exception {
        withBoundPeer(servlet, websocket, configure, (connection, listener) -> exchange.run(connection));
    }

    private void withGracefulPeer(HttpServlet servlet, Exchange exchange) throws Exception {
        withBoundPeer(servlet, null, server -> {
        }, true, (connection, listener) -> exchange.run(connection));
    }

    private void withBoundPeer(HttpServlet servlet, WebSocketHandler websocket, java.util.function.Consumer<NetaHttpServer> configure, BoundExchange exchange) throws Exception {
        withBoundPeer(servlet, websocket, configure, false, exchange);
    }

    private void withBoundPeer(HttpServlet servlet, WebSocketHandler websocket, java.util.function.Consumer<NetaHttpServer> configure, boolean drainAfterExchange, BoundExchange exchange) throws Exception {
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        NetaHttpServer server = new NetaHttpServer().http2(true);
        configure.accept(server);
        server.addServlet("/*", servlet);
        if (websocket != null) {
            server.addWebSocket("/socket", websocket);
        }
        Socket socket = null;
        Http2Connection connection = null;
        AtomicReference<Throwable> peerFailure = new AtomicReference<>();
        List<Thread> peerThreads = new java.util.concurrent.CopyOnWriteArrayList<>();
        TaskRunner.RealBackend peerBackend = new TaskRunner.RealBackend(task -> {
            Thread thread = new Thread(task, "scheme-peer-task");
            thread.setDaemon(true);
            thread.setUncaughtExceptionHandler((owner, failure) -> peerFailure.compareAndSet(null, failure));
            peerThreads.add(thread);
            return thread;
        });
        TaskRunner peerTasks = new TaskRunner(peerBackend);

        try {
            if (secure) {
                SslConfig config = new SslConfig();
                config.setSslContext(tls.server);
                config.setProtocols(new String[] { this.transport });
                server.ssl(config);
            }
            NetListen listener = ServletTestTransport.start(server, secure);

            socket = new Socket();
            socket.connect(new InetSocketAddress("localhost", listener.getListenPort()), 5000);
            socket.setSoTimeout(5000);
            if (secure) {
                SSLSocket encrypted = (SSLSocket) tls.client.getSocketFactory().createSocket(socket, "localhost", listener.getListenPort(), true);
                socket = encrypted;
                SSLParameters parameters = encrypted.getSSLParameters();
                parameters.setProtocols(new String[] { this.transport });
                parameters.setApplicationProtocols(new String[] { "h2" });
                parameters.setEndpointIdentificationAlgorithm("HTTPS");
                encrypted.setSSLParameters(parameters);
                encrypted.startHandshake();

                assertEquals(this.transport, encrypted.getSession().getProtocol());
                assertEquals("h2", encrypted.getApplicationProtocol());
            }
            socket.setSoTimeout(0);
            CountDownLatch settingsReceived = new CountDownLatch(1);
            AtomicInteger connectProtocol = new AtomicInteger();
            connection = new Http2Connection.Builder(true, peerTasks).socket(socket, "localhost").listener(new Http2Connection.Listener() {
                @Override
                public void onStream(Http2Stream stream) throws IOException {
                    stream.close(ErrorCode.REFUSED_STREAM, null);
                }

                @Override
                public void onSettings(Http2Connection connection, Settings settings) {
                    connectProtocol.set(settings.get(8));
                    settingsReceived.countDown();
                }
            }).build();
            connection.start(true, peerTasks);

            assertTrue(settingsReceived.await(5, TimeUnit.SECONDS), "server SETTINGS");
            assertEquals(1, connectProtocol.get(), "extended CONNECT advertised");

            exchange.run(connection, listener);
            if (drainAfterExchange) {
                assertEquals(0, connection.openStreamCount(), "all response streams completed");
                assertEquals(1, listener.getChannelCount(), "requests used one connection");
                assertFalse(socket.isClosed(), "peer remains available for the server drain");
                // Announce the client's shutdown while its reader can still answer the server's drain PING.
                connection.shutdown(ErrorCode.NO_ERROR);
                server.stop();
                assertEquals(0, listener.getChannelCount(), "server released the accepted connection");
            }
        } finally {
            try {
                if (connection != null) {
                    connection.close();
                } else if (socket != null) {
                    socket.close();
                }
            } finally {
                try {
                    server.stop();
                } finally {
                    peerBackend.shutdown();
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                    for (Thread thread : peerThreads) {
                        long remaining = deadline - System.nanoTime();
                        if (remaining > 0) {
                            TimeUnit.NANOSECONDS.timedJoin(thread, remaining);
                        }
                        assertFalse(thread.isAlive(), "peer task did not terminate: " + thread.getName());
                    }
                    if (peerFailure.get() != null) {
                        throw new AssertionError("independent peer background failure", peerFailure.get());
                    }
                }
            }
        }
    }
}
