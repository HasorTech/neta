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
import net.hasor.cobble.StringUtils;
import net.hasor.nhttp.server.HttpServlet;
import net.hasor.nhttp.server.NetaHttpServer;
import net.hasor.nhttp.server.ServletRequest;
import net.hasor.nhttp.server.ServletResponse;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ServletInitialLineLimitInteropTest {
    private static final int LIMIT = 64;

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void productionRoutesDifferentiateMethodAndTargetWithoutReorderingEarlierResponse(boolean routed) throws Exception {
        NetaHttpServer server = new NetaHttpServer().http2(routed).maxInitialLineLength(LIMIT);
        server.addServlet("/ok", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                response.write("earlier response");
            }
        });

        try {
            server.start(new InetSocketAddress("127.0.0.1", 0));
            InetSocketAddress address = server.getLocalAddress();
            String overlongMethod = request("X-A+".repeat(17), "/x");
            String overlongTarget = request("GET", "/" + "x".repeat(LIMIT));
            assertStatus(exchange(address, overlongMethod), 501);
            assertStatus(exchange(address, overlongTarget), 414);
            String replies = exchange(address, request("GET", "/ok") + overlongMethod);
            assertTrue(replies.startsWith("HTTP/1.1 200 "), replies);
            assertTrue(replies.indexOf("HTTP/1.1 501 ") > replies.indexOf("earlier response"), replies);
        } finally {
            server.stop();
        }
    }

    private static String request(String method, String target) {
        return method + " " + target + " HTTP/1.1\r\nHost: localhost\r\n\r\n";
    }

    private static String exchange(InetSocketAddress address, String request) throws IOException {
        try (Socket socket = new Socket()) {
            socket.connect(address, 5000);
            socket.setSoTimeout(5000);
            socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
            socket.getOutputStream().flush();
            return new String(socket.getInputStream().readAllBytes(), StandardCharsets.US_ASCII);
        }
    }

    private static void assertStatus(String response, int status) {
        assertTrue(response.startsWith("HTTP/1.1 " + status + " "), response);
        assertTrue(StringUtils.containsIgnoreCase(response, "\r\nConnection: close\r\n"), response);
    }
}
