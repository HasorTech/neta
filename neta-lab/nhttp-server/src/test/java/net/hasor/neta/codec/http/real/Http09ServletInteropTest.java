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
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.nhttp.server.HttpServlet;
import net.hasor.nhttp.server.NetaHttpServer;
import net.hasor.nhttp.server.ServletRequest;
import net.hasor.nhttp.server.ServletResponse;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

public class Http09ServletInteropTest {
    @ParameterizedTest(name = "HTTP/2 routing enabled: {0}")
    @ValueSource(booleans = { false, true })
    @Timeout(value = 20, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void simpleGetReachesServletAndReceivesOnlyTheBodyUntilEof(boolean routed) throws Exception {
        String body = "hello from the Servlet\n";
        Queue<List<String>> requests = new ConcurrentLinkedQueue<>();
        NetaHttpServer server = new NetaHttpServer().http2(routed);
        server.addServlet("/", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                requests.add(List.of(request.getMethod(), request.getRequestURI(), request.getProtocol()));
                response.setContentType("text/plain");
                response.setHeader("X-Servlet", "present");
                response.write(body);
            }
        });

        try {
            server.start(new InetSocketAddress("127.0.0.1", 0));
            try (Socket peer = new Socket()) {
                peer.connect(server.getLocalAddress(), 5000);
                peer.setSoTimeout(5000);
                peer.getOutputStream().write("GET /\r\n".getBytes(StandardCharsets.US_ASCII));
                peer.getOutputStream().flush();

                // Leave client output open so only the server can end this response.
                byte[] response = peer.getInputStream().readAllBytes();
                assertArrayEquals(body.getBytes(StandardCharsets.UTF_8), response);
            }
            assertEquals(List.of(List.of("GET", "/", "HTTP/0.9")), List.copyOf(requests));
        } finally {
            server.stop();
        }
    }
}
