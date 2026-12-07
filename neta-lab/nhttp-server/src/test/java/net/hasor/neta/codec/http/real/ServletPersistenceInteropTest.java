/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.*;
import org.eclipse.jetty.http.*;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "transport={0},version={1},async={2}", quoteTextArguments = false)
@MethodSource("parameters")
public class ServletPersistenceInteropTest {
    private static ServletInteropTls tls;
    private final  String            transport;
    private final  String            version;
    private final  boolean           async;

    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            for (String version : new String[] { "HTTP/1.0", "HTTP/1.1" }) {
                for (boolean async : new boolean[] { false, true })
                    result.add(new Object[] { transport, version, async });
            }
        }

        return result;
    }

    public ServletPersistenceInteropTest(String transport, String version, boolean async) {
        this.transport = transport;
        this.version = version;
        this.async = async;
    }

    @BeforeAll
    public static void prepareTrust() throws Exception {
        tls = ServletInteropTls.create();
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void keepAliveInsideATokenListSupportsASecondExchange() throws Exception {
        verify("Connection: x-hop, KeEp-AlIvE\r\n", "keep-alive", true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void keepAliveInALaterFieldSupportsASecondExchange() throws Exception {
        verify("Connection: x-hop\r\nConnection: keep-alive\r\n", "keep-alive", true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void extensionOptionsDoNotChangeTheVersionDefault() throws Exception {
        verify("Connection: x-hop\r\n", "keep-alive", StringUtils.equals(this.version, "HTTP/1.1"));
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void absentConnectionUsesTheVersionDefault() throws Exception {
        verify("", "keep-alive", StringUtils.equals(this.version, "HTTP/1.1"));
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closeInALaterFieldEndsTheConnectionAfterItsResponse() throws Exception {
        verify("Connection: keep-alive\r\nConnection: ClOsE\r\n", "keep-alive", false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closeInATokenListEndsTheConnectionAfterItsResponse() throws Exception {
        verify("Connection: keep-alive, close\r\n", "keep-alive", false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void responseCloseOverridesAPersistentRequest() throws Exception {
        verify("Connection: keep-alive\r\n", "close", false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void bufferedOverflowPreservesFramingAndPersistentSuccessor() throws Exception {
        verify("Connection: keep-alive\r\n", "keep-alive", true, true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void emptyStreamingResponseKeepsTheConnectionWithExplicitLength() throws Exception {
        verify("Connection: keep-alive\r\n", "keep-alive", true, false, "");
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void streamingResponseWithKnownLengthSupportsASecondExchange() throws Exception {
        verify("Connection: keep-alive\r\n", "keep-alive", true, false, "first-second");
    }

    private void verify(String requestHeaders, String responseConnection, boolean persistent) throws Exception {
        verify(requestHeaders, responseConnection, persistent, false);
    }

    private void verify(String requestHeaders, String responseConnection, boolean persistent, boolean overflow) throws Exception {
        verify(requestHeaders, responseConnection, persistent, overflow, null);
    }

    private void verify(String requestHeaders, String responseConnection, boolean persistent, boolean overflow, String streamedBody) throws Exception {
        ExecutorService workers = Executors.newSingleThreadExecutor();
        NetaHttpServer server = new NetaHttpServer().http2(true).executor(workers);
        if (overflow) {
            server.responseBufferLimit(8);
        }
        AtomicInteger requests = new AtomicInteger();

        boolean secure = !StringUtils.equals(this.transport, "TCP");
        if (secure) {
            SslConfig ssl = new SslConfig();
            ssl.setSslContext(tls.server);
            ssl.setProtocols(new String[] { this.transport });
            server.ssl(ssl);
        }

        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                requests.incrementAndGet();
                response.setHeader("Connection", responseConnection);
                if (streamedBody == null) {
                    response.write("complete");
                } else {
                    response.setContentLength(streamedBody.length());
                    response.startStreaming();
                    if (!streamedBody.isEmpty()) {
                        int split = streamedBody.indexOf('-');
                        response.write(streamedBody.substring(0, split));
                        response.flushBuffer();
                        response.write(streamedBody.substring(split));
                    }
                }
                if (overflow) {
                    assertThrows(IOException.class, () -> response.write("x"));
                    assertThrows(IOException.class, () -> response.getOutputStream().write('x'));
                    assertFalse(response.isCommitted());
                    assertFalse(response.isStreaming());
                    response.setHeader("x-after-overflow", "mutable");
                }
                if (async) {
                    AsyncContext context = request.startAsync();
                    context.setTimeout(0);
                    context.complete();
                }
            }
        });

        try {
            NetListen listener = ServletTestTransport.start(server, secure);
            try (Socket socket = secure ? tls.client.getSocketFactory().createSocket() : new Socket()) {
                socket.connect(new InetSocketAddress("localhost", listener.getListenPort()), 5000);
                socket.setSoTimeout(5000);
                if (socket instanceof SSLSocket encrypted) {
                    SSLParameters parameters = encrypted.getSSLParameters();
                    parameters.setProtocols(new String[] { this.transport });
                    parameters.setApplicationProtocols(new String[] { "http/1.1" });
                    parameters.setEndpointIdentificationAlgorithm("HTTPS");
                    encrypted.setSSLParameters(parameters);
                    encrypted.startHandshake();

                    assertEquals(this.transport, encrypted.getSession().getProtocol());
                    assertEquals("http/1.1", encrypted.getApplicationProtocol());
                }
                exchange(socket, requestHeaders, overflow, streamedBody);
                // Wait for the container's cleanup, not just the response becoming visible.
                workers.submit(() -> {
                }).get(3, TimeUnit.SECONDS);

                if (persistent) {
                    exchange(socket, "Connection: close\r\n", overflow, streamedBody);
                    workers.submit(() -> {
                    }).get(3, TimeUnit.SECONDS);
                }

                assertEquals(-1, socket.getInputStream().read(), "connection did not end after the final response");
                assertEquals(persistent ? 2 : 1, requests.get());
            }
        } finally {
            try {
                server.stop();
            } finally {
                workers.shutdownNow();
                assertTrue(workers.awaitTermination(3, TimeUnit.SECONDS));
            }
        }
    }

    private void exchange(Socket socket, String headers, boolean overflow, String streamedBody) throws IOException {
        socket.getOutputStream().write(("GET /probe " + this.version + "\r\nHost: localhost\r\n" + headers + "\r\n").getBytes(StandardCharsets.US_ASCII));
        socket.getOutputStream().flush();
        ParsedResponse response = new ParsedResponse();

        HttpParser parser = new HttpParser(response);
        byte[] input = new byte[257];

        while (!response.complete) {
            int count = socket.getInputStream().read(input);
            assertTrue(count >= 0, "premature EOF on the same connection, content-length=" + response.headers.get("Content-Length"));
            ByteBuffer bytes = ByteBuffer.wrap(input, 0, count);
            while (bytes.hasRemaining() && !response.complete) {
                int position = bytes.position();
                parser.parseNext(bytes);
                assertTrue(bytes.position() > position, "Jetty parser made no progress");
            }
            assertFalse(bytes.hasRemaining(), "unexpected bytes after response");
        }

        assertEquals(this.version, response.version.toString());
        assertEquals(200, response.status);
        if (streamedBody == null) {
            assertEquals("8", response.headers.get("Content-Length"));
            assertEquals("complete", response.content.toString(StandardCharsets.US_ASCII));
        } else {
            if (StringUtils.equals(this.version, "HTTP/1.0")) {
                assertEquals(Integer.toString(streamedBody.length()), response.headers.get("Content-Length"));
                assertNull(response.headers.get("Transfer-Encoding"));
            } else {
                assertEquals("chunked", response.headers.get("Transfer-Encoding"));
                assertNull(response.headers.get("Content-Length"));
            }
            assertEquals(streamedBody, response.content.toString(StandardCharsets.US_ASCII));
        }
        if (overflow) {
            assertEquals("mutable", response.headers.get("x-after-overflow"));
        }
    }

    private static class ParsedResponse implements HttpParser.ResponseHandler {
        private final ByteArrayOutputStream content = new ByteArrayOutputStream();
        private final HttpFields            headers = new HttpFields();
        private       HttpVersion           version;
        private       int                   status;
        private       boolean               complete;

        @Override
        public boolean startResponse(HttpVersion version, int status, String reason) {
            this.version = version;
            this.status = status;
            return false;
        }

        @Override
        public void parsedHeader(HttpField field) {
            this.headers.add(field);
        }

        @Override
        public boolean headerComplete() {
            return false;
        }

        @Override
        public boolean content(ByteBuffer content) {
            byte[] bytes = new byte[content.remaining()];
            content.get(bytes);
            this.content.writeBytes(bytes);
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
