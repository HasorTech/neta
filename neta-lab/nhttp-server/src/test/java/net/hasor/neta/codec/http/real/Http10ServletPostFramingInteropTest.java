/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.nhttp.server.HttpServlet;
import net.hasor.nhttp.server.NetaHttpServer;
import net.hasor.nhttp.server.ServletRequest;
import net.hasor.nhttp.server.ServletResponse;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class Http10ServletPostFramingInteropTest {
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void servletRejectsAnUnframedHttp10PostBeforeDispatch(boolean routed) throws Exception {
        AtomicInteger posts = new AtomicInteger();
        NetaHttpServer server = new NetaHttpServer().http2(routed);
        server.addServlet("/echo", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                response.write("earlier response");
            }

            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                posts.incrementAndGet();
                response.write("body=" + request.getBodyAsString());
            }
        });

        try {
            server.start(new InetSocketAddress("127.0.0.1", 0));
            InetSocketAddress address = server.getLocalAddress();
            String unframed = "POST /echo HTTP/1.0\r\nHost: localhost\r\nConnection: close\r\n\r\n";
            String rejected = exchange(address, unframed.substring(0, unframed.length() - 1), "\n");
            assertStatus(rejected, 400);
            assertEquals(0, posts.get());

            String earlier = "GET /echo HTTP/1.1\r\nHost: localhost\r\n\r\n";
            String ordered = exchange(address, earlier + unframed);
            assertStatus(ordered, 200);
            int earlierBody = ordered.indexOf("earlier response");
            assertTrue(earlierBody >= 0, ordered);
            assertTrue(ordered.indexOf(" 400 ") > earlierBody, ordered);
            assertEquals(0, posts.get());

            String empty = exchange(address, "POST /echo HTTP/1.0\r\nHost: localhost\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
            assertStatus(empty, 200);
            assertTrue(empty.endsWith("body="), empty);
            String body = exchange(address, "POST /echo HTTP/1.0\r\nHost: localhost\r\nContent-Length: 3\r\nConnection: close\r\n\r\n", "abc");
            assertStatus(body, 200);
            assertTrue(body.endsWith("body=abc"), body);
            String modern = exchange(address, "POST /echo HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
            assertStatus(modern, 200);
            assertTrue(modern.endsWith("body="), modern);
            assertEquals(3, posts.get());
        } finally {
            server.stop();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http10UsesAcceptEncodingOnlyForUnsupportedContentCoding(boolean routed) throws Exception {
        NetaHttpServer server = new NetaHttpServer().http2(routed);
        server.addServlet("/representation", new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                String body = request.getBodyAsString();
                if (request.getHeader(HttpHeaderNames.CONTENT_ENCODING) != null) {
                    response.setHeader(HttpHeaderNames.ACCEPT_ENCODING, "identity");
                    response.sendError(415, "Unsupported content coding");
                    return;
                }
                if (!StringUtils.equals(request.getContentType(), "text/plain")) {
                    response.sendError(415, "Unsupported media type");
                    return;
                }
                response.write(body);
            }
        });

        try {
            server.start(new InetSocketAddress("127.0.0.1", 0));
            InetSocketAddress address = server.getLocalAddress();
            String start = "POST /representation HTTP/1.0\r\nHost: localhost\r\nContent-Length: 3\r\nConnection: close\r\n";

            String coding = exchange(address, start + "Content-Type: text/plain\r\nContent-Encoding: test-coding\r\n\r\n", "abc");
            assertTrue(coding.startsWith("HTTP/1.0 415 "), coding);
            assertEquals(List.of("identity"), acceptEncodings(coding));
            assertTrue(StringUtils.substringAfter(coding, "\r\n\r\n").contains("Unsupported content coding"), coding);

            String media = exchange(address, start + "Content-Type: application/octet-stream\r\n\r\n", "abc");
            assertTrue(media.startsWith("HTTP/1.0 415 "), media);
            assertEquals(List.of(), acceptEncodings(media));
            assertTrue(StringUtils.substringAfter(media, "\r\n\r\n").contains("Unsupported media type"), media);

            String supported = exchange(address, start + "Content-Type: text/plain\r\n\r\n", "abc");
            assertTrue(supported.startsWith("HTTP/1.0 200 "), supported);
            assertEquals("abc", StringUtils.substringAfter(supported, "\r\n\r\n"));
        } finally {
            server.stop();
        }
    }

    private static List<String> acceptEncodings(String response) {
        return StringUtils.substringBefore(response, "\r\n\r\n").lines().filter(line -> StringUtils.startsWithIgnoreCase(line, "Accept-Encoding:")).map(line -> StringUtils.substringAfter(line, ":").trim()).toList();
    }

    private static String exchange(InetSocketAddress address, String... fragments) throws IOException {
        try (Socket socket = new Socket()) {
            socket.connect(address, 5000);
            socket.setSoTimeout(5000);
            for (String fragment : fragments) {
                socket.getOutputStream().write(fragment.getBytes(StandardCharsets.US_ASCII));
                socket.getOutputStream().flush();
            }
            return new String(socket.getInputStream().readAllBytes(), StandardCharsets.US_ASCII);
        }
    }

    private static void assertStatus(String response, int status) {
        assertTrue(response.startsWith("HTTP/1.0 " + status + " ") || response.startsWith("HTTP/1.1 " + status + " "), response);
    }
}
