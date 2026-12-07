/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.nhttp.server.HttpServlet;
import net.hasor.nhttp.server.NetaHttpServer;
import net.hasor.nhttp.server.ServletRequest;
import net.hasor.nhttp.server.ServletResponse;
import okhttp3.OkHttpClient;
import okhttp3.Protocol;
import okhttp3.Request;
import okhttp3.Response;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

public class ServletContentTypeMetadataInteropTest {
    private static final String TYPE         = "text/plain; charset=UTF-8; note=\"a;b\"";
    private static final String INITIAL_TYPE = "text/plain";
    private static final String NO_TYPE      = "absent";

    @ParameterizedTest
    @ValueSource(strings = { "HTTP/1.0", "HTTP/1.1", "HTTP/2" })
    @Timeout(value = 20, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void publicMetadataMatchesWireContentType(String version) throws Exception {
        NetaHttpServer server = new NetaHttpServer().http2(true);
        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                switch (request.getRequestPath()) {
                    case "/typed" -> response.setContentType(TYPE);
                    case "/unset" -> {
                    }
                    case "/set-header" -> response.setHeader("CoNtEnT-TyPe", TYPE);
                    case "/add-header" -> response.addHeader("CONTENT-TYPE", TYPE);
                    case "/replace-header" -> {
                        response.setContentType(INITIAL_TYPE);
                        response.setHeader("Content-Type", TYPE);
                    }
                    case "/reject-null" -> {
                        response.setContentType(TYPE);
                        assertThrows(IllegalArgumentException.class, () -> response.setContentType(null));
                    }
                    default -> throw new AssertionError(request.getRequestPath());
                }
                response.write(StringUtils.defaultString(response.getContentType(), NO_TYPE));
            }
        });
        Protocol protocol = StringUtils.equals("HTTP/2", version) ? Protocol.H2_PRIOR_KNOWLEDGE : Protocol.HTTP_1_1;
        OkHttpClient client = new OkHttpClient.Builder().protocols(List.of(protocol)).readTimeout(5, TimeUnit.SECONDS).build();
        try {
            server.start(new InetSocketAddress("127.0.0.1", 0));
            int port = server.getLocalAddress().getPort();
            List<String> targets = List.of("/typed", "/unset", "/set-header", "/add-header", "/replace-header", "/reject-null");
            assertAll(version, targets.stream().map(target -> () -> {
                String expected = StringUtils.equals("/unset", target) ? null : TYPE;
                if (StringUtils.equals("HTTP/1.0", version)) {
                    assertHttp10(port, target, expected);
                } else {
                    assertHttp(port, target, expected, protocol, client);
                }
            }));
        } finally {
            client.connectionPool().evictAll();
            client.dispatcher().executorService().shutdownNow();
            server.stop();
        }
    }

    private static void assertHttp(int port, String target, String expected, Protocol protocol, OkHttpClient client) throws IOException {
        Request request = new Request.Builder().url("http://127.0.0.1:" + port + target).build();
        try (Response response = client.newCall(request).execute()) {
            assertEquals(200, response.code(), target);
            assertEquals(protocol, response.protocol(), target);
            assertEquals(expected == null ? List.of() : List.of(expected), response.headers(HttpHeaderNames.CONTENT_TYPE), target);
            assertNotNull(response.body(), target);
            assertEquals(StringUtils.defaultString(expected, NO_TYPE), response.body().string(), target + " servlet getter");
        }
    }

    private static void assertHttp10(int port, String target, String expected) throws IOException {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress("127.0.0.1", port), 5_000);
            socket.setSoTimeout(5_000);
            String request = "GET " + target + " HTTP/1.0\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n";
            socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
            BufferedReader wire = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
            String status = wire.readLine();
            assertNotNull(status, target);
            assertTrue(StringUtils.startsWith(status, "HTTP/1.0 200 "), status);
            String contentType = null;
            String line;
            while (StringUtils.isNotEmpty(line = wire.readLine())) {
                int colon = line.indexOf(':');
                if (StringUtils.equalsIgnoreCase(HttpHeaderNames.CONTENT_TYPE, line.substring(0, colon))) {
                    assertNull(contentType, target);
                    contentType = line.substring(colon + 1).strip();
                }
            }
            assertEquals(expected, contentType, target);
            assertEquals(StringUtils.defaultString(expected, NO_TYPE), wire.readLine(), target + " servlet getter");
        }
    }
}
