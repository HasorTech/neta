/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.nhttp.server.*;
import org.eclipse.jetty.http.BadMessageException;
import org.eclipse.jetty.http.HttpField;
import org.eclipse.jetty.http.HttpParser;
import org.eclipse.jetty.http.HttpVersion;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class Http1PipelinedServerInteropTest {
    @Test
    public void jettyParsesTwentyOrderedBufferedResponses() throws Exception {
        exchange(false, false);
    }

    @Test
    public void jettyParsesAStreamingHeadBeforeTheFollowingResponses() throws Exception {
        exchange(true, false);
    }

    @Test
    public void asynchronousHeadKeepsItsPlaceInThePipeline() throws Exception {
        exchange(false, true);
    }

    @Test
    public void asynchronousStreamingHeadEndsBeforeTheFollowingResponses() throws Exception {
        exchange(true, true);
    }

    @Test
    public void http10KeepAliveAllowsAFixedResponseThenStreamingEndsAtEof() throws Exception {
        for (boolean routed : new boolean[] { false, true }) {
            http10FixedThenStreaming(routed);
        }
    }

    private void http10FixedThenStreaming(boolean routed) throws Exception {
        CountDownLatch finish = new CountDownLatch(1);
        NetaHttpServer server = new NetaHttpServer().http2(routed);
        server.addServlet("/legacy", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                response.setHeader("Connection", "keep-alive");
                if (StringUtils.equals(request.getParameter("mode"), "fixed")) {
                    response.write("fixed");
                    return;
                }

                response.write("prefix-");
                response.flushBuffer();
                try {
                    if (!finish.await(5, TimeUnit.SECONDS)) {
                        throw new IOException("stream was not released");
                    }
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new IOException(failure);
                }
                response.write("tail");
            }
        });

        int port;
        try (ServerSocket reservation = new ServerSocket(0)) {
            port = reservation.getLocalPort();
        }
        try {
            server.start(new InetSocketAddress("127.0.0.1", port));
            try (Socket socket = new Socket()) {
                socket.connect(new InetSocketAddress("127.0.0.1", port), 5000);
                socket.setSoTimeout(5000);
                Responses responses = new Responses(HttpVersion.HTTP_1_0);
                HttpParser parser = new HttpParser(responses);

                sendHttp10(socket, "fixed");
                while (responses.bodies.isEmpty()) {
                    assertTrue(readHttp10(socket, parser), "unexpected EOF");
                }
                assertEquals(List.of("fixed"), responses.bodies);
                assertEquals("5", responses.contentLength);
                assertEquals("keep-alive", responses.connection);
                assertNull(responses.transferEncoding);

                parser.reset();
                sendHttp10(socket, "stream");
                while (responses.current.length() < "prefix-".length()) {
                    assertTrue(readHttp10(socket, parser), "unexpected EOF");
                }
                assertEquals("prefix-", responses.current.toString());
                assertEquals(List.of("fixed"), responses.bodies);
                assertNull(responses.contentLength);
                assertNull(responses.transferEncoding);
                assertEquals("close", responses.connection);

                finish.countDown();
                while (readHttp10(socket, parser)) {
                }
                parser.atEOF();
                parser.parseNext(ByteBuffer.allocate(0));
                assertEquals(List.of("fixed", "prefix-tail"), responses.bodies);
            }
        } finally {
            finish.countDown();
            server.stop();
        }
    }

    private static void sendHttp10(Socket socket, String mode) throws IOException {
        String request = "GET /legacy?mode=" + mode + " HTTP/1.0\r\nConnection: keep-alive\r\n\r\n";
        socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
        socket.getOutputStream().flush();
    }

    private static boolean readHttp10(Socket socket, HttpParser parser) throws IOException {
        byte[] input = new byte[137];
        int count = socket.getInputStream().read(input);
        if (count < 0) {
            return false;
        }

        ByteBuffer bytes = ByteBuffer.wrap(input, 0, count);
        while (bytes.hasRemaining()) {
            int before = bytes.position();
            parser.parseNext(bytes);
            assertTrue(bytes.position() > before, "Jetty parser made no progress");
        }
        return true;
    }

    private void exchange(boolean streaming, boolean asynchronous) throws Exception {
        CountDownLatch firstEntered = new CountDownLatch(1);
        CountDownLatch finishFirst = new CountDownLatch(1);
        CompletableFuture<AsyncContext> asyncHead = new CompletableFuture<>();
        NetaHttpServer server = new NetaHttpServer().http2(false);
        server.addServlet("/pipeline", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                String id = request.getParameter("id");
                String authorization = Integer.parseInt(id) % 3 == 1 ? null : "Bearer test-" + id;
                assertEquals(authorization, request.getHeader("Authorization"), "credentials for request " + id);
                response.write("reply-" + id + "-");
                if (StringUtils.equals(id, "0")) {
                    if (streaming) {
                        response.flushBuffer();
                    }
                    if (asynchronous) {
                        asyncHead.complete(request.startAsync());
                        return;
                    }

                    firstEntered.countDown();
                    try {
                        if (!finishFirst.await(5, TimeUnit.SECONDS)) {
                            throw new IOException("first response was not released");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IOException(e);
                    }
                }
                response.write("done");
            }
        });
        int port;
        try (ServerSocket reservation = new ServerSocket(0)) {
            port = reservation.getLocalPort();
        }
        try {
            server.start(new InetSocketAddress("127.0.0.1", port));
            try (Socket socket = new Socket()) {
                socket.connect(new InetSocketAddress("127.0.0.1", port), 5000);
                socket.setSoTimeout(5000);
                StringBuilder requests = new StringBuilder();
                List<String> expected = new ArrayList<>();

                for (int i = 0; i < 20; i++) {
                    requests.append("GET /pipeline?id=").append(i).append(" HTTP/1.1\r\nHost: localhost\r\n");
                    if (i % 3 != 1) {
                        requests.append("Authorization: Bearer test-").append(i).append("\r\n");
                    }
                    requests.append("\r\n");
                    expected.add("reply-" + i + "-done");
                }

                socket.getOutputStream().write(requests.toString().getBytes(StandardCharsets.US_ASCII));
                socket.getOutputStream().flush();
                if (asynchronous) {
                    AsyncContext async = asyncHead.get(5, TimeUnit.SECONDS);
                    async.getResponse().write("done");
                    async.complete();
                } else {
                    assertTrue(firstEntered.await(5, TimeUnit.SECONDS));

                    finishFirst.countDown();
                }

                Responses responses = new Responses();
                HttpParser parser = new HttpParser(responses);
                byte[] input = new byte[137];

                while (responses.bodies.size() < expected.size()) {
                    int count = socket.getInputStream().read(input);
                    assertTrue(count >= 0, "early EOF after " + responses.bodies);
                    ByteBuffer bytes = ByteBuffer.wrap(input, 0, count);
                    while (bytes.hasRemaining()) {
                        int before = bytes.position();
                        parser.parseNext(bytes);
                        if (parser.isComplete()) {
                            parser.reset();
                        }
                        assertTrue(bytes.position() > before, "Jetty parser made no progress");
                    }
                }
                assertEquals(expected, responses.bodies);
            }
        } finally {
            finishFirst.countDown();
            server.stop();
        }
    }

    private static final class Responses implements HttpParser.ResponseHandler {
        private final List<String>  bodies  = new ArrayList<>();
        private final StringBuilder current = new StringBuilder();
        private final HttpVersion   version;
        private       String        contentLength;
        private       String        transferEncoding;
        private       String        connection;

        private Responses() {
            this(HttpVersion.HTTP_1_1);
        }

        private Responses(HttpVersion version) {
            this.version = version;
        }

        @Override
        public boolean startResponse(HttpVersion version, int status, String reason) {
            assertEquals(this.version, version);
            assertEquals(200, status);
            current.setLength(0);
            this.contentLength = null;
            this.transferEncoding = null;
            this.connection = null;
            return false;
        }

        @Override
        public boolean content(ByteBuffer content) {
            current.append(StandardCharsets.US_ASCII.decode(content));
            return false;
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
        public boolean messageComplete() {
            bodies.add(current.toString());
            return true;
        }

        @Override
        public void parsedHeader(HttpField field) {
            String name = field.getName();
            if (StringUtils.equalsIgnoreCase("Content-Length", name)) {
                this.contentLength = field.getValue();
            } else if (StringUtils.equalsIgnoreCase("Transfer-Encoding", name)) {
                this.transferEncoding = field.getValue();
            } else if (StringUtils.equalsIgnoreCase("Connection", name)) {
                this.connection = field.getValue();
            }
        }

        @Override
        public void earlyEOF() {
            fail("Jetty reported early EOF");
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
