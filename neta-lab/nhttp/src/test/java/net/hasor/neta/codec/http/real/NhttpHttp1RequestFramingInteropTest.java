/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.codec.http.HttpVersion;
import net.hasor.neta.http.client.HttpClientConfig;
import net.hasor.neta.http.client.HttpClientResponse;
import net.hasor.neta.http.client.NetaHttpClient;
import net.hasor.nhttp.client.HttpClient;
import net.hasor.nhttp.client.HttpVersionPolicy;
import net.hasor.nhttp.client.Response;
import net.hasor.nhttp.request.ContentBody;
import net.hasor.nhttp.request.Request;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

class NhttpHttp1RequestFramingInteropTest {
    private static final int    TIMEOUT_MILLIS = 5_000;
    private static final String BODY           = "ABC\r\n";

    @ParameterizedTest
    @CsvSource({ "current,AUTO", "current,HTTP_1_1", "legacySync,AUTO", "legacySync,HTTP_1_1", "legacyAsync,AUTO", "legacyAsync,HTTP_1_1" })
    void framesFirstRequestForPeerVersion(String client, HttpVersionPolicy policy) throws Exception {
        boolean chunked = policy == HttpVersionPolicy.HTTP_1_1;
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (ServerSocket listener = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            listener.setSoTimeout(TIMEOUT_MILLIS);
            Future<Void> peer = executor.submit(() -> {
                try (Socket socket = listener.accept()) {
                    socket.setSoTimeout(TIMEOUT_MILLIS);
                    BufferedReader wire = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
                    verifyRequest(wire, socket.getLocalPort(), chunked);
                    String version = chunked ? "HTTP/1.1" : "HTTP/1.0";
                    socket.getOutputStream().write((version + " 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
                    assertEquals(-1, wire.read(), "the client must not add CRLF outside the framed request");
                    return null;
                }
            });

            Request request = new Request.Builder().url("http://127.0.0.1:" + listener.getLocalPort() + "/framing").header("Host", "different.example").addHeader("host", "another.example").post(ContentBody.stream(() -> new ByteArrayInputStream(BODY.getBytes(StandardCharsets.US_ASCII)))).build();
            int status;
            try {
                status = execute(client, policy, request);
            } finally {
                peer.get(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
            }
            assertEquals(200, status);
        } finally {
            executor.shutdownNow();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "current", "legacySync", "legacyAsync" })
    void retainsUntypedHttp10ResponseAsBinary(String client) throws Exception {
        assertHttp10Response(client, 200);
    }

    @ParameterizedTest
    @CsvSource({ "current,301", "current,302", "legacySync,301", "legacySync,302", "legacyAsync,301", "legacyAsync,302" })
    void returnsHttp10PostRedirectToTheCaller(String client, int status) throws Exception {
        assertHttp10Response(client, status);
    }

    private static void assertHttp10Response(String client, int status) throws Exception {
        byte[] body = { 0, 13, 10, (byte) 0x80, (byte) 0xff };
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (ServerSocket listener = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            listener.setSoTimeout(TIMEOUT_MILLIS);
            String origin = "http://127.0.0.1:" + listener.getLocalPort();
            boolean redirected = status != 200;
            String location = redirected ? origin + "/redirected" : null;
            Future<Void> peer = executor.submit(() -> {
                try (Socket socket = listener.accept()) {
                    socket.setSoTimeout(TIMEOUT_MILLIS);
                    BufferedReader wire = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
                    assertEquals(redirected ? "POST /untyped HTTP/1.1" : "GET /untyped HTTP/1.1", wire.readLine());
                    String line = wire.readLine();
                    while (line != null && !line.isEmpty()) {
                        line = wire.readLine();
                    }
                    assertEquals("", line);

                    String locationLine = "";
                    if (redirected) {
                        readBody(wire);
                        locationLine = "Location: " + location + "\r\n";
                    }
                    String headers = "HTTP/1.0 " + status + " Response\r\n" + locationLine + "Content-Length: " + body.length + "\r\n\r\n";
                    socket.getOutputStream().write(headers.getBytes(StandardCharsets.US_ASCII));
                    socket.getOutputStream().write(body);
                }
                return null;
            });

            Request.Builder builder = new Request.Builder().url(origin + "/untyped");
            if (redirected) {
                builder.post(ContentBody.text(BODY));
            }
            Request request = builder.build();
            if (StringUtils.equals("current", client)) {
                try (HttpClient http = HttpClient.newBuilder().versionPolicy(HttpVersionPolicy.AUTO).callTimeout(TIMEOUT_MILLIS).build()) {
                    Response response = http.newCall(request).execute();
                    assertEquals(status, response.statusCode());
                    assertEquals(HttpVersion.HTTP_1_0, response.version());
                    assertEquals(location, response.header("Location"));
                    assertNull(response.header("Content-Type"));
                    assertArrayEquals(body, response.bodyBytes());
                }
            } else {
                try (NetaHttpClient http = new NetaHttpClient(new HttpClientConfig())) {
                    HttpClientResponse response = StringUtils.equals("legacyAsync", client) ? http.executeAsync(request).get(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS) : http.execute(request, TIMEOUT_MILLIS);
                    assertEquals(status, response.statusCode());
                    assertEquals(HttpVersion.HTTP_1_0, response.version());
                    assertEquals(location, response.header("Location"));
                    assertNull(response.header("Content-Type"));
                    assertArrayEquals(body, response.bodyBytes());
                }
            }
            peer.get(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
        } finally {
            executor.shutdownNow();
        }
    }

    private static int execute(String client, HttpVersionPolicy policy, Request request) throws Exception {
        if (StringUtils.equals("current", client)) {
            try (HttpClient http = HttpClient.newBuilder().versionPolicy(policy).callTimeout(TIMEOUT_MILLIS).build()) {
                return http.newCall(request).execute().statusCode();
            }
        }

        HttpClientConfig config = new HttpClientConfig().versionPolicy(net.hasor.neta.http.client.HttpVersionPolicy.valueOf(policy.name()));
        try (NetaHttpClient http = new NetaHttpClient(config)) {
            if (StringUtils.equals("legacyAsync", client)) {
                return http.executeAsync(request).get(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS).statusCode();
            }
            return http.execute(request, TIMEOUT_MILLIS).statusCode();
        }
    }

    private static void verifyRequest(BufferedReader wire, int port, boolean chunked) throws IOException {
        assertEquals("POST /framing HTTP/1.1", wire.readLine());
        Map<String, String> headers = new HashMap<>();
        while (true) {
            String line = wire.readLine();
            assertNotNull(line);
            if (line.isEmpty()) {
                break;
            }
            int colon = line.indexOf(':');
            String name = line.substring(0, colon).toLowerCase(Locale.ROOT);
            String previous = headers.put(name, line.substring(colon + 1).trim());
            if (StringUtils.equals("host", name)) {
                assertNull(previous, "Host must occur exactly once");
            }
        }

        assertEquals("close", headers.get("connection"));
        assertEquals("127.0.0.1:" + port, headers.get("host"));
        if (chunked) {
            assertEquals("chunked", headers.get("transfer-encoding"));
            assertFalse(headers.containsKey("content-length"));
            assertEquals(Integer.toHexString(BODY.length()), wire.readLine());
            readBody(wire);
            assertEquals('\r', wire.read());
            assertEquals('\n', wire.read());
            assertEquals("0", wire.readLine());
            assertEquals("", wire.readLine());
        } else {
            assertFalse(headers.containsKey("transfer-encoding"));
            assertEquals(Integer.toString(BODY.length()), headers.get("content-length"));
            readBody(wire);
        }
    }

    private static void readBody(BufferedReader wire) throws IOException {
        for (int i = 0; i < BODY.length(); i++) {
            assertEquals(BODY.charAt(i), wire.read(), "body offset " + i);
        }
    }
}
