/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import net.hasor.nhttp.server.HttpServlet;
import net.hasor.nhttp.server.NetaHttpServer;
import net.hasor.nhttp.server.ServletRequest;
import net.hasor.nhttp.server.ServletResponse;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ServletDefaultInitialLineLimitInteropTest {
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void defaultSupportsTheRecommendedRequestLineLength(boolean routed) throws Exception {
        NetaHttpServer server = createServer(routed);
        try {
            server.start(new InetSocketAddress("127.0.0.1", 0));
            InetSocketAddress address = server.getLocalAddress();
            assertAccepted(exchange(address, 8000));
            assertAccepted(exchange(address, 8192));
            assertTooLong(exchange(address, 8193));
        } finally {
            server.stop();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void explicitSmallerLimitRemainsInEffect(boolean routed) throws Exception {
        NetaHttpServer server = createServer(routed).maxInitialLineLength(512);
        try {
            server.start(new InetSocketAddress("127.0.0.1", 0));
            InetSocketAddress address = server.getLocalAddress();
            assertAccepted(exchange(address, 512));
            assertTooLong(exchange(address, 513));
        } finally {
            server.stop();
        }
    }

    private static NetaHttpServer createServer(boolean routed) {
        NetaHttpServer server = new NetaHttpServer().http2(routed);
        server.addServlet("/probe", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                response.write("initial line accepted");
            }
        });
        return server;
    }

    private static String exchange(InetSocketAddress address, int lineBytes) throws IOException {
        String start = "GET /probe?mark=";
        String end = " HTTP/1.1";
        String line = start + "x".repeat(lineBytes - start.length() - end.length()) + end;
        assertEquals(lineBytes, line.getBytes(StandardCharsets.US_ASCII).length);
        String request = line + "\r\nHost: localhost\r\nConnection: close\r\n\r\n";

        try (Socket socket = new Socket()) {
            socket.connect(address, 5000);
            socket.setSoTimeout(5000);
            socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
            socket.getOutputStream().flush();
            return new String(socket.getInputStream().readAllBytes(), StandardCharsets.US_ASCII);
        }
    }

    private static void assertAccepted(String response) {
        assertTrue(response.startsWith("HTTP/1.1 200 "), response);
        assertTrue(response.endsWith("initial line accepted"), response);
    }

    private static void assertTooLong(String response) {
        assertTrue(response.startsWith("HTTP/1.1 414 "), response);
    }
}
