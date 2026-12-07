/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.StringUtils;
import net.hasor.nhttp.server.HttpServlet;
import net.hasor.nhttp.server.NetaHttpServer;
import net.hasor.nhttp.server.ServletRequest;
import net.hasor.nhttp.server.ServletResponse;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ServletVersionRejectionInteropTest {
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void rejectsUnsupportedWireVersionWithAnExplanation(boolean automaticRouting) throws Exception {
        AtomicInteger invocations = new AtomicInteger();
        NetaHttpServer server = new NetaHttpServer().http2(automaticRouting);
        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) {
                invocations.incrementAndGet();
            }
        });

        try {
            server.start(new InetSocketAddress("127.0.0.1", 0));
            try (Socket peer = new Socket()) {
                peer.connect(server.getLocalAddress(), 5_000);
                peer.setSoTimeout(5_000);
                String request = "GET /resource HTTP/4.0\r\nHost: localhost\r\nConnection: close\r\n\r\n";
                peer.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
                String wire = new String(peer.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
                assertTrue(StringUtils.startsWith(wire, "HTTP/1.1 505 "), wire);
                String content = StringUtils.substringAfter(wire, "\r\n\r\n");
                assertTrue(StringUtils.contains(content, "Unsupported HTTP major version"), wire);
                assertTrue(StringUtils.contains(content, "HTTP/1.0"), wire);
                assertTrue(StringUtils.contains(content, "HTTP/1.1"), wire);
                assertEquals(0, invocations.get());
            }
        } finally {
            server.stop();
        }
    }
}
