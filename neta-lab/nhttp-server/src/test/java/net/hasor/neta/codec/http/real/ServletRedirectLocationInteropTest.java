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
import java.util.ArrayList;
import java.util.Collections;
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

public class ServletRedirectLocationInteropTest {
    private static final List<String> VALID_LOCATIONS   = List.of("", "#", "#anchor", "?page=2", "../manual?item=a,b#", "/folder%20name?item=a%2Fb#detail?step/one", "//example.test/next#anchor", "https://[v1.t]/next#anchor", "urn:example:report", "ftp://reader@example.test/manual", "HtTp://example.test/next");
    private static final List<String> INVALID_LOCATIONS = List.of("/folder name", "/path%GG", "/page#anchor%2", "HtTp://reader@example.test/next", "https://:443/next", "http:///next", "//reader@example.test/next");

    @ParameterizedTest
    @ValueSource(strings = { "HTTP/1.0", "HTTP/1.1", "HTTP/2" })
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void redirectPreservesValidUriReferences(String version) throws Exception {
        assertRedirects(version, VALID_LOCATIONS, false);
    }

    @ParameterizedTest
    @ValueSource(strings = { "HTTP/1.0", "HTTP/1.1", "HTTP/2" })
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void invalidUriReferencesFailBeforeChangingTheResponse(String version) throws Exception {
        assertRedirects(version, INVALID_LOCATIONS, true);
    }

    @ParameterizedTest
    @ValueSource(strings = { "HTTP/1.0", "HTTP/1.1", "HTTP/2" })
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void directAssignmentsValidateBeforeReplacingOrAppending(String version) throws Exception {
        assertLocations(version, new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) {
                response.setStatus(201);
                switch (request.getRequestPath()) {
                    case "/0" -> {
                        response.setHeader("LoCaTiOn", "../original");
                        assertThrows(IllegalArgumentException.class, () -> response.setHeader("lOcAtIoN", "/folder name"));
                        assertThrows(IllegalArgumentException.class, () -> response.setHeader("LOCATION", null));
                        assertEquals("../original", response.getHeader(HttpHeaderNames.LOCATION));
                        response.setHeader(HttpHeaderNames.LOCATION, "");
                    }
                    case "/1" -> {
                        response.addHeader("LOCATION", "/original#anchor");
                        assertThrows(IllegalArgumentException.class, () -> response.addHeader("location", "/bad%2"));
                        assertThrows(IllegalArgumentException.class, () -> response.addHeader("Location", null));
                        assertEquals(List.of("/original#anchor"), List.copyOf(response.getHeaders(HttpHeaderNames.LOCATION)));
                    }
                    case "/2" -> {
                        response.addHeader("Location", "urn:example:report");
                        response.setHeader("X-Note", "ordinary header text");
                        assertEquals("ordinary header text", response.getHeader("X-Note"));
                    }
                    default -> throw new AssertionError("Unexpected request path");
                }
                assertFalse(response.isCommitted());
                assertEquals(201, response.getStatus());
            }
        }, 201, List.of("", "/original#anchor", "urn:example:report"));
    }

    private static void assertRedirects(String version, List<String> locations, boolean invalid) throws Exception {
        assertLocations(version, new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                int locationIndex = Integer.parseInt(request.getRequestPath().substring(1));
                try {
                    response.sendRedirect(locations.get(locationIndex));
                } catch (IllegalArgumentException failure) {
                    assertTrue(invalid);
                    assertFalse(response.isCommitted());
                    assertEquals(200, response.getStatus());
                    assertNull(response.getHeader(HttpHeaderNames.LOCATION));
                    response.sendError(400, "Invalid location");
                }
            }
        }, invalid ? 400 : 302, invalid ? Collections.nCopies(locations.size(), null) : locations);
    }

    private static void assertLocations(String version, HttpServlet servlet, int expectedStatus, List<String> locations) throws Exception {
        NetaHttpServer server = new NetaHttpServer().http2(true);
        server.addServlet("/*", servlet);
        OkHttpClient client = new OkHttpClient.Builder().protocols(List.of(Protocol.H2_PRIOR_KNOWLEDGE)).followRedirects(false).readTimeout(5, TimeUnit.SECONDS).build();
        try {
            server.start(new InetSocketAddress("127.0.0.1", 0));
            int port = server.getLocalAddress().getPort();
            for (int i = 0; i < locations.size(); i++) {
                String target = "/" + i;
                String location = locations.get(i);
                List<String> expectedLocations = location == null ? List.of() : List.of(location);
                if (StringUtils.equals("HTTP/2", version)) {
                    Request request = new Request.Builder().url("http://127.0.0.1:" + port + target).build();
                    try (Response response = client.newCall(request).execute()) {
                        assertEquals(Protocol.H2_PRIOR_KNOWLEDGE, response.protocol());
                        assertEquals(expectedStatus, response.code());
                        assertEquals(expectedLocations, response.headers(HttpHeaderNames.LOCATION));
                    }
                } else {
                    assertHttp1Response(port, version, target, expectedStatus, expectedLocations);
                }
            }
        } finally {
            client.connectionPool().evictAll();
            client.dispatcher().executorService().shutdownNow();
            server.stop();
        }
    }

    private static void assertHttp1Response(int port, String version, String target, int expectedStatus, List<String> expectedLocations) throws IOException {
        try (Socket peer = new Socket()) {
            peer.connect(new InetSocketAddress("127.0.0.1", port), 5000);
            peer.setSoTimeout(5000);
            String request = "GET " + target + ' ' + version + "\r\nHost: localhost\r\nConnection: close\r\n\r\n";
            peer.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
            BufferedReader response = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.US_ASCII));
            String status = response.readLine();
            assertNotNull(status);
            assertTrue(status.startsWith(version + ' ' + expectedStatus + ' '), status);
            List<String> locations = new ArrayList<>();
            for (String line = response.readLine(); line != null && !line.isEmpty(); line = response.readLine()) {
                int delimiter = line.indexOf(':');
                if (delimiter > 0 && StringUtils.equalsIgnoreCase(HttpHeaderNames.LOCATION, line.substring(0, delimiter))) {
                    locations.add(StringUtils.strip(line.substring(delimiter + 1), " \t"));
                }
            }
            assertEquals(expectedLocations, locations);
        }
    }
}
