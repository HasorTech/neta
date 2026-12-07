/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.*;
import org.eclipse.jetty.http.BadMessageException;
import org.eclipse.jetty.http.HttpField;
import org.eclipse.jetty.http.HttpParser;
import org.eclipse.jetty.http.HttpVersion;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "transport={0}, protocolRouting={1}", quoteTextArguments = false)
@MethodSource("parameters")
public class HttpContinueInteropTest {
    private static ServletInteropTls tls;

    public static Collection<Object[]> parameters() {
        List<Object[]> cases = new ArrayList<>();
        for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            cases.add(new Object[] { transport, false });
            cases.add(new Object[] { transport, true });
        }

        return cases;
    }

    private final String  transport;
    private final boolean protocolRouting;

    public HttpContinueInteropTest(String transport, boolean protocolRouting) {
        this.transport = transport;
        this.protocolRouting = protocolRouting;
    }

    @BeforeAll
    public static void pinLoopbackCertificate() throws Exception {
        tls = ServletInteropTls.create();
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http10IgnoresContinueAndReusesTheConnectionAfterTheFinalResponse() throws Exception {
        exchange(HttpVersion.HTTP_1_0, "Expect: 100-continue\r\n", false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http11WaitingPeerReceivesContinueBeforeSendingItsBody() throws Exception {
        exchange(HttpVersion.HTTP_1_1, "Expect: 100-continue\r\n", true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http11ContinueListsAndDuplicatesAreEquivalent() throws Exception {
        for (String fields : new String[] { "Expect: ,100-Continue, ,100-continue,\r\n", "Expect: 100-continue\r\nExpect: 100-CONTINUE\r\n" }) {
            exchange(HttpVersion.HTTP_1_1, fields, true);
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http11BlankFirstFieldCannotHideALaterContinue() throws Exception {
        exchange(HttpVersion.HTTP_1_1, "Expect: \t\r\nExpect: 100-continue\r\n", true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http10AlsoIgnoresContinueLists() throws Exception {
        exchange(HttpVersion.HTTP_1_0, "Expect: ,100-Continue, ,100-continue,\r\n", false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void emptyExpectationListDoesNotProduceAnInterimResponse() throws Exception {
        exchange(HttpVersion.HTTP_1_1, "Expect: , ,\t,\r\n", false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unsupportedLaterFieldRejectsBeforeContinueOrBody() throws Exception {
        AtomicInteger dispatched = new AtomicInteger();
        NetaHttpServer server = server(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) {
                dispatched.incrementAndGet();
            }
        });

        try {
            try (Socket socket = connect(server)) {
                write(socket, "POST /upload HTTP/1.1\r\nHost: localhost\r\nContent-Length: 2\r\n" + "Expect: 100-continue\r\nExpect: extension=\"one,100-continue,two\"\r\n\r\n");
                Response rejected = readResponse(socket);
                assertEquals(417, rejected.status, "all expectations must be considered before sending 100");
                assertEquals("close", rejected.connection);
                assertEquals(rejected.body.length(), rejected.length);
                assertEquals(-1, socket.getInputStream().read());
                assertEquals(0, dispatched.get());
            }
        } finally {
            server.stop();
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void continueWaitsForTheEarlierHttp11FinalResponse() throws Exception {
        pipeline(HttpVersion.HTTP_1_1);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void continueUsesItsOwnVersionAfterAnEarlierHttp10Request() throws Exception {
        pipeline(HttpVersion.HTTP_1_0);
    }

    private void pipeline(HttpVersion firstVersion) throws Exception {
        CompletableFuture<AsyncContext> first = new CompletableFuture<>();
        NetaHttpServer server = server(new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                response.setHeader("Connection", "keep-alive");
                response.write("first");
                first.complete(request.startAsync());
            }

            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                response.setHeader("Connection", "close");
                response.write("received:" + request.getBodyAsString());
            }
        });

        try {
            try (Socket socket = connect(server)) {
                write(socket, "GET /head " + firstVersion + "\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n");
                AsyncContext pending = first.get(5, TimeUnit.SECONDS);
                write(socket, "POST /upload HTTP/1.1\r\nHost: localhost\r\nContent-Length: 2\r\nExpect: 100-continue\r\n\r\n");
                socket.setSoTimeout(300);
                assertThrows(SocketTimeoutException.class, () -> socket.getInputStream().read(), "100 overtook the pending final response");
                socket.setSoTimeout(5000);
                pending.complete();
                Response head = readResponse(socket);
                assertEquals(200, head.status);
                assertEquals(firstVersion, head.version);
                assertEquals("first", head.body.toString());
                assertContinue(readResponse(socket));
                write(socket, "ab");
                Response result = readResponse(socket);
                assertEquals(200, result.status);
                assertEquals(HttpVersion.HTTP_1_1, result.version);
                assertEquals("received:ab", result.body.toString());
                assertEquals(result.body.length(), result.length);
                assertEquals("close", result.connection);
                assertEquals(-1, socket.getInputStream().read());
            }
        } finally {
            server.stop();
        }
    }

    private void exchange(HttpVersion version, String expectations, boolean waitForContinue) throws Exception {
        NetaHttpServer server = server(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                response.setHeader("Connection", "keep-alive");
                response.write("received:" + request.getBodyAsString());
            }

            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                response.setHeader("Connection", "close");
                response.write("next");
            }
        });
        try {
            try (Socket socket = connect(server)) {
                write(socket, "POST /upload " + version + "\r\nHost: localhost\r\nConnection: keep-alive\r\n" + expectations + "Content-Length: 2\r\n\r\n");
                if (waitForContinue) {
                    assertContinue(readResponse(socket));
                }
                write(socket, "ab");
                Response result = readResponse(socket);
                assertEquals(200, result.status, "HTTP/1.0 must not receive an interim response");
                assertEquals(version, result.version);
                assertEquals("received:ab", result.body.toString());
                assertEquals(result.body.length(), result.length);
                write(socket, "GET /next " + version + "\r\nHost: localhost\r\nConnection: close\r\n\r\n");
                Response next = readResponse(socket);
                assertEquals(200, next.status);
                assertEquals(version, next.version);
                assertEquals("next", next.body.toString());
                assertEquals(4, next.length);
                assertEquals("close", next.connection);
                assertEquals(-1, socket.getInputStream().read(), "extra response after the final message");
            }
        } finally {
            server.stop();
        }
    }

    private NetaHttpServer server(HttpServlet servlet) {
        NetaHttpServer server = new NetaHttpServer().http2(this.protocolRouting);
        if (!StringUtils.equals(this.transport, "TCP")) {
            SslConfig ssl = new SslConfig();
            ssl.setSslContext(tls.server);
            ssl.setProtocols(new String[] { this.transport });
            server.ssl(ssl);
        }

        server.addServlet("/*", servlet);
        return server;
    }

    private Socket connect(NetaHttpServer server) throws Exception {
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        NetListen listener = ServletTestTransport.start(server, secure);

        Socket socket = secure ? tls.client.getSocketFactory().createSocket() : new Socket();

        try {
            socket.connect(new InetSocketAddress("localhost", listener.getListenPort()), 5000);
            socket.setSoTimeout(5000);
            if (socket instanceof SSLSocket ssl) {
                SSLParameters parameters = ssl.getSSLParameters();
                parameters.setEndpointIdentificationAlgorithm("HTTPS");
                parameters.setProtocols(new String[] { this.transport });
                parameters.setApplicationProtocols(new String[] { "http/1.1" });
                ssl.setSSLParameters(parameters);
                ssl.startHandshake();
                assertEquals(this.transport, ssl.getSession().getProtocol());
            }
            return socket;
        } catch (Throwable failure) {
            socket.close();
            throw failure;
        }
    }

    private static void assertContinue(Response interim) {
        assertEquals(100, interim.status);
        assertEquals(HttpVersion.HTTP_1_1, interim.version);
        assertEquals("", interim.body.toString());
        assertEquals(-1, interim.length);
        assertFalse(interim.transferEncoding);
    }

    private static void write(Socket socket, String text) throws IOException {
        socket.getOutputStream().write(text.getBytes(StandardCharsets.US_ASCII));
        socket.getOutputStream().flush();
    }

    private static Response readResponse(Socket socket) throws IOException {
        Response response = new Response();
        HttpParser parser = new HttpParser(response);

        while (!response.complete) {
            int value = socket.getInputStream().read();
            assertTrue(value >= 0, "connection closed before a complete response");
            ByteBuffer bytes = ByteBuffer.wrap(new byte[] { (byte) value });
            parser.parseNext(bytes);
            assertFalse(bytes.hasRemaining(), "Jetty parser made no progress");
        }

        return response;
    }

    private static final class Response implements HttpParser.ResponseHandler {
        private final StringBuilder body   = new StringBuilder();
        private       HttpVersion   version;
        private       int           status;
        private       long          length = -1;
        private       boolean       transferEncoding;
        private       String        connection;
        private       boolean       complete;

        @Override
        public boolean startResponse(HttpVersion version, int status, String reason) {
            this.version = version;
            this.status = status;
            return false;
        }

        @Override
        public void parsedHeader(HttpField field) {
            if (StringUtils.equalsIgnoreCase(field.getName(), "content-length")) {
                this.length = field.getLongValue();
            } else if (StringUtils.equalsIgnoreCase(field.getName(), "transfer-encoding")) {
                this.transferEncoding = true;
            } else if (StringUtils.equalsIgnoreCase(field.getName(), "connection")) {
                this.connection = field.getValue();
            }
        }

        @Override
        public boolean content(ByteBuffer content) {
            this.body.append(StandardCharsets.US_ASCII.decode(content));
            return false;
        }

        @Override
        public boolean messageComplete() {
            this.complete = true;
            return true;
        }

        @Override
        public boolean headerComplete() {
            return false;
        }

        @Override
        public boolean contentComplete() {
            return false;
        }

        @Override
        public void earlyEOF() {
            fail("Jetty reported a truncated response");
        }

        @Override
        public void badMessage(BadMessageException error) {
            throw new AssertionError(error);
        }

        @Override
        public int getHeaderCacheSize() {
            return 0;
        }
    }
}
