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
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.nhttp.server.HttpServlet;
import net.hasor.nhttp.server.NetaHttpServer;
import net.hasor.nhttp.server.ServletRequest;
import net.hasor.nhttp.server.ServletResponse;
import okhttp3.internal.http2.*;
import okio.BufferedSource;
import okio.ByteString;
import okio.Okio;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

public class ServletRepresentationFieldsInteropTest {
    private static final List<String> LOCATIONS = List.of("../print?id=%23", "HtTpS://example.test/report", "ftp://reader@example.test/archive", "", "//example.test/printed", "urn:example:publication");
    private static final List<String> TAGS      = List.of("\"v1\"", "W/\"revision\\one\"", "\"\"", "W/\"\"", "\"\u0080\u00ff\"", "\"comma,a\"");

    @ParameterizedTest
    @ValueSource(strings = { "HTTP/1.0", "HTTP/1.1", "HTTP/2" })
    @Timeout(value = 20, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void preservesRepresentationFieldsOn201And304(String version) throws Exception {
        verify(version, null);
    }

    @ParameterizedTest
    @ValueSource(strings = { "HTTP/1.0", "HTTP/1.1", "HTTP/2" })
    @Timeout(value = 20, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rejectsInvalidContentLocationBeforeReplacingOrAppending(String version) throws Exception {
        verify(version, HttpHeaderNames.CONTENT_LOCATION);
    }

    @ParameterizedTest
    @ValueSource(strings = { "HTTP/1.0", "HTTP/1.1", "HTTP/2" })
    @Timeout(value = 20, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rejectsInvalidEntityTagBeforeReplacingOrAppending(String version) throws Exception {
        verify(version, HttpHeaderNames.ETAG);
    }

    private static void verify(String version, String invalidField) throws Exception {
        NetaHttpServer server = new NetaHttpServer().http2(true);
        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                int index = Integer.parseInt(request.getRequestPath().substring(1));
                int status = status(index);
                response.setStatus(status);
                if (status == 201) {
                    response.setHeader("cOnTeNt-LoCaTiOn", LOCATIONS.get(index));
                    response.addHeader("eTaG", TAGS.get(index));
                } else {
                    assertEquals("*", request.getHeader(HttpHeaderNames.IF_NONE_MATCH));
                    response.addHeader("cOnTeNt-LoCaTiOn", LOCATIONS.get(index));
                    response.setHeader("eTaG", TAGS.get(index));
                }
                if (StringUtils.equals(HttpHeaderNames.CONTENT_LOCATION, invalidField)) {
                    assertInvalidAssignments(response, HttpHeaderNames.CONTENT_LOCATION, LOCATIONS.get(index), null, "/doc#anchor", "https://example.test/doc#", "/file name", "/path%GG", "https:///report", "HtTpS://reader@example.test/report", "http://:80/report", "//reader@example.test/report");
                } else if (StringUtils.equals(HttpHeaderNames.ETAG, invalidField)) {
                    assertInvalidAssignments(response, HttpHeaderNames.ETAG, TAGS.get(index), null, "", "w/\"tag\"", "\"two words\"", "\"a\"b\"", "\"a\\\"b\"", "\"\u007f\"", "\"\u0100\"", "*");
                }
                assertFalse(response.isCommitted());
                assertEquals(status, response.getStatus());
                if (status == 201) {
                    response.write("created");
                }
            }
        });

        try {
            server.start(new InetSocketAddress("127.0.0.1", 0));
            int count = invalidField == null ? LOCATIONS.size() : 1;
            if (StringUtils.equals("HTTP/2", version)) {
                verifyHttp2(server.getLocalAddress(), count);
            } else {
                for (int i = 0; i < count; i++) {
                    verifyHttp1(server.getLocalAddress(), version, i);
                }
            }
        } finally {
            server.stop();
        }
    }

    private static void assertInvalidAssignments(ServletResponse response, String name, String previous, String... invalidValues) {
        for (String value : invalidValues) {
            assertThrows(IllegalArgumentException.class, () -> response.setHeader(name, value));
            assertThrows(IllegalArgumentException.class, () -> response.addHeader(name, value));
            assertEquals(List.of(previous), List.copyOf(response.getHeaders(name)));
        }
    }

    private static int status(int index) {
        return index % 2 == 0 ? 201 : 304;
    }

    private static void verifyHttp1(InetSocketAddress address, String version, int index) throws Exception {
        try (Socket socket = new Socket()) {
            socket.connect(address, 5000);
            socket.setSoTimeout(5000);
            String condition = status(index) == 304 ? "If-None-Match: *\r\n" : "";
            String request = "GET /" + index + ' ' + version + "\r\nHost: localhost\r\nConnection: close\r\n" + condition + "\r\n";
            socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
            BufferedReader peer = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.ISO_8859_1));
            String statusLine = peer.readLine();
            assertNotNull(statusLine);
            assertTrue(statusLine.startsWith(version + ' ' + status(index) + ' '), statusLine);

            List<String> locations = new ArrayList<>();
            List<String> tags = new ArrayList<>();
            for (String line = peer.readLine(); line != null && !line.isEmpty(); line = peer.readLine()) {
                int delimiter = line.indexOf(':');
                String name = line.substring(0, delimiter);
                String value = StringUtils.strip(line.substring(delimiter + 1), " \t");
                if (StringUtils.equalsIgnoreCase(HttpHeaderNames.CONTENT_LOCATION, name)) {
                    locations.add(value);
                } else if (StringUtils.equalsIgnoreCase(HttpHeaderNames.ETAG, name)) {
                    tags.add(value);
                }
            }
            assertEquals(List.of(LOCATIONS.get(index)), locations);
            assertEquals(List.of(TAGS.get(index)), tags);
            if (status(index) == 201) {
                assertEquals("created", peer.readLine());
            } else {
                assertNull(peer.readLine());
            }
        }
    }

    private static void verifyHttp2(InetSocketAddress address, int count) throws Exception {
        try (Socket socket = new Socket()) {
            socket.connect(address, 5000);
            socket.setSoTimeout(5000);
            try (Http2Reader reader = new Http2Reader(Okio.buffer(Okio.source(socket)), true); Http2Writer writer = new Http2Writer(Okio.buffer(Okio.sink(socket)), true)) {
                writer.connectionPreface();
                writer.settings(new Settings());
                Http2Peer peer = new Http2Peer();
                reader.readConnectionPreface(peer);
                writer.applyAndAckSettings(peer.settings);

                for (int i = 0; i < count; i++) {
                    verifyHttp2Stream(reader, writer, peer, i);
                }
            }
        }
    }

    private static void verifyHttp2Stream(Http2Reader reader, Http2Writer writer, Http2Peer peer, int index) throws IOException {
        int streamId = index * 2 + 1;
        List<Header> fields = new ArrayList<>(List.of(new Header(":method", "GET"), new Header(":scheme", "http"), new Header(":authority", "localhost"), new Header(":path", "/" + index)));
        if (status(index) == 304) {
            fields.add(new Header(HttpHeaderNames.IF_NONE_MATCH, "*"));
        }
        writer.headers(true, streamId, fields);
        writer.flush();
        while (peer.streamId != streamId || peer.endedStreamId != streamId) {
            assertTrue(reader.nextFrame(false, peer), "end of input before response completion");
        }
        assertEquals(List.of(Integer.toString(status(index))), peer.values(":status"));
        assertEquals(List.of(LOCATIONS.get(index)), peer.values(HttpHeaderNames.CONTENT_LOCATION));
        assertEquals(List.of(TAGS.get(index)), peer.values(HttpHeaderNames.ETAG));
    }

    private static final class Http2Peer implements Http2Reader.Handler {
        private Settings     settings;
        private List<Header> headers;
        private int          streamId;
        private int          endedStreamId;

        private List<String> values(String name) {
            List<String> matches = new ArrayList<>();
            for (Header header : this.headers) {
                if (StringUtils.equals(name, header.name.utf8())) {
                    matches.add(new String(header.value.toByteArray(), StandardCharsets.ISO_8859_1));
                }
            }
            return matches;
        }

        @Override
        public void data(boolean endStream, int id, BufferedSource source, int length) throws IOException {
            source.skip(length);
            if (endStream) {
                this.endedStreamId = id;
            }
        }

        @Override
        public void headers(boolean endStream, int id, int associatedStreamId, List<Header> headerBlock) {
            this.streamId = id;
            this.headers = headerBlock;
            if (endStream) {
                this.endedStreamId = id;
            }
        }

        @Override
        public void settings(boolean clearPrevious, Settings value) {
            this.settings = value;
        }

        @Override
        public void rstStream(int id, ErrorCode error) {
            throw new AssertionError("Unexpected stream reset: " + id + " " + error);
        }

        @Override
        public void goAway(int lastStreamId, ErrorCode error, ByteString debugData) {
            throw new AssertionError("Unexpected GOAWAY: " + error);
        }

        @Override
        public void ackSettings() {
        }

        @Override
        public void ping(boolean ack, int payload1, int payload2) {
        }

        @Override
        public void windowUpdate(int id, long increment) {
        }

        @Override
        public void priority(int id, int dependency, int weight, boolean exclusive) {
        }

        @Override
        public void pushPromise(int id, int promisedId, List<Header> headerBlock) {
            throw new AssertionError("Unexpected push promise: " + promisedId);
        }

        @Override
        public void alternateService(int id, String origin, ByteString protocol, String host, int port, long maxAge) {
        }
    }
}
