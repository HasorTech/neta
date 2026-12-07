/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.codec.http.HttpBodyCoding;
import net.hasor.neta.codec.http.HttpBodyCodingEncoder;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.*;
import net.hasor.nhttp.server.connector.ResponseDateObservation;
import okhttp3.Headers;
import okhttp3.internal.concurrent.TaskRunner;
import okhttp3.internal.http2.*;
import okio.BufferedSource;
import okio.Okio;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class ServletRangeInteropTest {
    private static final String               CONTENT_TYPE     = "MuLtIpArT/ByTeRaNgEs; boundary=\"ranges\"";
    private static final String               MULTI_RANGE      = "bytes=2-4, 99-";
    private static final String               SPACED_RANGE     = "ByTeS= \t2-4";
    private static final String               MIXED_SUFFIX     = "ByTeS= -000,2-4";
    private static final String               ZERO_SUFFIXES    = "bytes=-000,-0";
    private static final String               BODY             = "--ranges\r\nContent-Type: text/plain\r\nContent-Range: bytes 2-4/10\r\n\r\n234\r\n--ranges--\r\n";
    private static final String               EXTENSION        = "--ranges\r\nContent-Type: text/plain\r\nContent-Range: exampleunit 1.2-4.3/25\r\n\r\n234\r\n--ranges--\r\n";
    private static final List<String>         SINGLE_RANGES    = List.of("bytes=2-4", "ByTeS= , -3,,", "bytes=9223372036854775808-", "exampleunit=1.2-4.3");
    private static final String               FULL             = "0123456789";
    private static final String               PARTIAL          = "234";
    private static final String               RANGE            = "bytes=2-4";
    private static final String               CONTENT_RANGE    = "bytes 2-4/10";
    private static final String               OUTSIDE_RANGE    = "bytes=20-";
    private static final String               LARGE_LENGTH     = "184467440737095516160";
    private static final String               RANGE_ERROR      = "unsatisfied";
    private static final String               TAG              = "\"v1\"";
    private static final String               STALE_TAG        = "\"previous\"";
    private static final String               WEAK_TAG         = "W/" + TAG;
    private static final String               MODIFIED         = "Fri, 01 Jan 2021 00:00:00 GMT";
    private static final String               STALE_DATE       = "Thu, 31 Dec 2020 23:59:59 GMT";
    private static final String               STALE_ASCTIME    = "Thu Dec 31 23:59:59 2020";
    private static final List<String>         CURRENT_DATES    = List.of(MODIFIED, "Friday, 01-Jan-21 00:00:00 GMT", "Fri Jan  1 00:00:00 2021");
    private static final String               LEAP_SECOND      = "Sat, 31 Dec 2016 23:59:60 GMT";
    private static final Map<String, String>  SHARED_METADATA  = Map.of(HttpHeaderNames.ETAG, TAG, HttpHeaderNames.CACHE_CONTROL, "public, max-age=3600", HttpHeaderNames.EXPIRES, "Fri, 01 Jan 2027 00:00:00 GMT", HttpHeaderNames.CONTENT_LOCATION, "/representation", HttpHeaderNames.VARY, "Accept-Language");
    private static final Map<String, String>  EXTRA_METADATA   = Map.of(HttpHeaderNames.CONTENT_TYPE, "text/plain", HttpHeaderNames.CONTENT_LANGUAGE, "en", HttpHeaderNames.LAST_MODIFIED, MODIFIED);
    private static final List<RangeCondition> INVALID_PARTIALS = List.of(new RangeCondition(null, null), new RangeCondition(null, TAG), new RangeCondition("bytes=4-2", null), new RangeCondition("bytes=0-x", null), new RangeCondition("bytes=-0", null), new RangeCondition(ZERO_SUFFIXES, TAG), new RangeCondition(RANGE, STALE_TAG), new RangeCondition(RANGE, WEAK_TAG), new RangeCondition(RANGE, STALE_DATE), new RangeCondition(RANGE, STALE_ASCTIME), new RangeCondition(RANGE, "Thursday, 31-Dec-20 23:59:59 GMT"));
    private static       ServletInteropTls    tls;

    @BeforeAll
    public static void pinLoopbackCertificate() throws Exception {
        tls = ServletInteropTls.create();
    }

    @ParameterizedTest
    @ValueSource(strings = { "TCP", "TLSv1.2", "TLSv1.3" })
    public void http1OriginRejectsMultipartForOneRequestedRange(String transport) throws Exception {
        try (Peer peer = new Peer(transport)) {
            for (String version : List.of("HTTP/1.0", "HTTP/1.1")) {
                for (String range : SINGLE_RANGES) {
                    String wire = peer.exchange(version, "/buffered", range);
                    assertTrue(StringUtils.isEmpty(wire), "unexpected response for " + range + ": " + wire);
                }
                assertTrue(StringUtils.isEmpty(peer.exchange(version, "/streaming", "bytes=2-4")));
                assertEquals("", peer.exchange(version, "/buffered", ZERO_SUFFIXES));
                String wire = peer.exchange(version, "/buffered", MULTI_RANGE);
                assertTrue(wire.startsWith(version + " 206 "), wire);
                assertEquals(BODY, StringUtils.substringAfter(wire, "\r\n\r\n"));
                String mixed = peer.exchange(version, "/buffered", MIXED_SUFFIX);
                assertTrue(mixed.startsWith(version + " 206 "), mixed);
                assertEquals(BODY, StringUtils.substringAfter(mixed, "\r\n\r\n"));
                String extension = peer.exchange(version, "/buffered", "exampleunit=1.2-4.3,11.2-14.3");
                assertTrue(extension.startsWith(version + " 206 "), extension);
                assertEquals(EXTENSION, StringUtils.substringAfter(extension, "\r\n\r\n"));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "TCP", "TLSv1.2", "TLSv1.3" })
    public void http1OriginRejectsPartialResponsesForInapplicableRequests(String transport) throws Exception {
        try (Peer peer = new Peer(transport)) {
            List<Executable> rejected = new ArrayList<>();
            for (String version : List.of("HTTP/1.0", "HTTP/1.1")) {
                for (RangeCondition condition : INVALID_PARTIALS) {
                    rejected.add(() -> {
                        String wire = peer.exchange(version, "/unconditional", condition.range, condition.ifRange);
                        assertEquals("", wire, version + " " + condition);
                    });
                }
            }
            assertAll(rejected);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "TCP", "TLSv1.2", "TLSv1.3" })
    public void http2OriginRejectsInapplicablePartialResponsesAndReusesTheConnection(String transport) throws Exception {
        try (Peer peer = new Peer(transport); Http2Connection connection = peer.http2()) {
            List<Executable> rejected = new ArrayList<>();
            for (RangeCondition condition : INVALID_PARTIALS) {
                rejected.add(() -> assertReset(peer.request(connection, "/unconditional", condition.range, condition.ifRange), condition.toString()));
            }
            rejected.add(() -> assertHttp2Representation(peer, connection, RANGE, TAG, true));
            assertAll(rejected);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "TCP", "TLSv1.2", "TLSv1.3" })
    public void http1OriginPreservesMetadataAcrossFullAndPartialResponses(String transport) throws Exception {
        try (Peer peer = new Peer(transport)) {
            for (String version : List.of("HTTP/1.0", "HTTP/1.1")) {
                assertHttp1Representation(peer, version, null, null, false);
                assertHttp1Representation(peer, version, "unknown-unit=0-2", TAG, false);
                assertHttp1Representation(peer, version, RANGE, null, true);
                assertHttp1Representation(peer, version, SPACED_RANGE, TAG, true);
                assertHttp1Representation(peer, version, RANGE, TAG, true);
                for (String ifRange : CURRENT_DATES) {
                    assertHttp1Representation(peer, version, RANGE, ifRange, true);
                }
                assertHttp1Representation(peer, version, RANGE, STALE_TAG, false);
                assertHttp1Representation(peer, version, RANGE, WEAK_TAG, false);
                assertHttp1Representation(peer, version, RANGE, STALE_DATE, false);
                assertHttp1Representation(peer, version, "bytes=-0", TAG, false);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "TCP", "TLSv1.2", "TLSv1.3" })
    public void http2OriginPreservesMetadataAcrossFullAndPartialResponses(String transport) throws Exception {
        try (Peer peer = new Peer(transport); Http2Connection connection = peer.http2()) {
            assertHttp2Representation(peer, connection, null, null, false);
            assertHttp2Representation(peer, connection, "unknown-unit=0-2", TAG, false);
            assertHttp2Representation(peer, connection, RANGE, null, true);
            assertHttp2Representation(peer, connection, SPACED_RANGE, TAG, true);
            assertHttp2Representation(peer, connection, RANGE, TAG, true);
            for (String ifRange : CURRENT_DATES) {
                assertHttp2Representation(peer, connection, RANGE, ifRange, true);
            }
            assertHttp2Representation(peer, connection, RANGE, STALE_TAG, false);
            assertHttp2Representation(peer, connection, RANGE, WEAK_TAG, false);
            assertHttp2Representation(peer, connection, RANGE, STALE_DATE, false);
            assertHttp2Representation(peer, connection, "bytes=-0", TAG, false);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "TCP", "TLSv1.2", "TLSv1.3" })
    public void malformedAndStaleLeapSecondCannotAuthorize206(String transport) throws Exception {
        try (Peer peer = new Peer(transport); Http2Connection h2 = peer.http2()) {
            String[] validators = { "invalid-if-range-date", LEAP_SECOND };
            List<Executable> rejected = new ArrayList<>();
            for (String version : List.of("HTTP/1.0", "HTTP/1.1")) {
                for (String validator : validators) {
                    rejected.add(() -> {
                        String wire = peer.exchange(version, "/unconditional", RANGE, validator);
                        assertFalse(wire.startsWith(version + " 206 "), () -> validator + " produced invalid " + wire.lines().findFirst().orElse(""));
                    });
                }
                rejected.add(() -> {
                    String wire = peer.exchange(version, "/without-last-modified", RANGE, "invalid-if-range-date");
                    assertFalse(wire.startsWith(version + " 206 "), () -> "no Last-Modified produced invalid " + wire.lines().findFirst().orElse(""));
                });
            }
            for (String validator : validators) {
                rejected.add(() -> assertNoPartialContent(peer.request(h2, "/unconditional", RANGE, validator), validator));
            }
            rejected.add(() -> assertNoPartialContent(peer.request(h2, "/without-last-modified", RANGE, "invalid-if-range-date"), "no Last-Modified"));
            rejected.add(() -> assertHttp2Representation(peer, h2, RANGE, TAG, true));
            assertAll(rejected);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "TCP", "TLSv1.2", "TLSv1.3" })
    public void dateValidatorsPreserveLeapSecondsAndAllowOmittedMetadata(String transport) throws Exception {
        try (Peer peer = new Peer(transport); Http2Connection h2 = peer.http2()) {
            for (String date : List.of(LEAP_SECOND, "Saturday, 31-Dec-16 23:59:60 GMT", "Sat Dec 31 23:59:60 2016")) {
                assertPartialContent(peer, h2, "/leap-second", date);
            }
            assertPartialContent(peer, h2, "/without-last-modified", MODIFIED);

            for (String neighbor : List.of("Sat, 31 Dec 2016 23:59:59 GMT", "Sun, 01 Jan 2017 00:00:00 GMT")) {
                for (String version : List.of("HTTP/1.0", "HTTP/1.1")) {
                    String wire = peer.exchange(version, "/leap-second", RANGE, neighbor);
                    assertFalse(wire.startsWith(version + " 206 "), wire);
                }
                assertNoPartialContent(peer.request(h2, "/leap-second", RANGE, neighbor), neighbor);
            }
        }
    }

    private static void assertPartialContent(Peer peer, Http2Connection h2, String target, String date) throws IOException {
        for (String version : List.of("HTTP/1.0", "HTTP/1.1")) {
            String wire = peer.exchange(version, target, RANGE, date);
            assertTrue(wire.startsWith(version + " 206 "), wire);
            assertTrue(wire.endsWith("\r\n\r\n" + PARTIAL), wire);
        }
        Http2Stream stream = peer.request(h2, target, RANGE, date);
        assertEquals("206", stream.takeHeaders().get(":status"));
        try (BufferedSource body = Okio.buffer(stream.getSource())) {
            assertEquals(PARTIAL, body.readUtf8());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "TCP", "TLSv1.2", "TLSv1.3" })
    public void unsatisfiedRangesUseTheApplicationRepresentationLength(String transport) throws Exception {
        try (Peer peer = new Peer(transport); Http2Connection h2 = peer.http2()) {
            assertUnsatisfiedRange(peer, h2, "/resource-range", OUTSIDE_RANGE, 416, "ByTeS */10", RANGE_ERROR);
            assertUnsatisfiedRange(peer, h2, "/resource-range/empty", OUTSIDE_RANGE, 416, "bytes */0", RANGE_ERROR);
            assertUnsatisfiedRange(peer, h2, "/resource-range/large", "bytes=" + LARGE_LENGTH + "-", 416, "bytes */" + LARGE_LENGTH, RANGE_ERROR);
            assertUnsatisfiedRange(peer, h2, "/resource-range/omit", OUTSIDE_RANGE, 416, null, RANGE_ERROR);
            assertUnsatisfiedRange(peer, h2, "/resource-range", "items=20-", 416, "items */3", RANGE_ERROR);
            assertUnsatisfiedRange(peer, h2, "/resource-range", "unknown-unit=20-", 200, null, FULL);
            assertUnsatisfiedRange(peer, h2, "/resource-range", null, 200, null, FULL);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "TCP", "TLSv1.2", "TLSv1.3" })
    public void malformedDeclaredContentRangeCannotCommit416(String transport) throws Exception {
        try (Peer peer = new Peer(transport); Http2Connection h2 = peer.http2()) {
            List<Executable> rejected = new ArrayList<>();
            for (String selector : List.of("unknown-length", "signed-length", "separator", "bounds")) {
                String path = "/resource-range/" + selector;
                for (String version : List.of("HTTP/1.0", "HTTP/1.1")) {
                    rejected.add(() -> {
                        String wire = peer.exchange(version, path, OUTSIDE_RANGE);
                        assertTrue(StringUtils.isEmpty(wire), selector + ": " + wire);
                    });
                }
                rejected.add(() -> assertReset(peer.request(h2, path, OUTSIDE_RANGE), selector));
            }
            assertAll(rejected);
            assertUnsatisfiedRange(peer, h2, "/resource-range", OUTSIDE_RANGE, 416, "ByTeS */10", RANGE_ERROR);
        }
    }

    private static void assertUnsatisfiedRange(Peer peer, Http2Connection connection, String target, String range, int status, String contentRange, String expectedBody) throws IOException {
        List<String> expectedField = contentRange == null ? List.of() : List.of(contentRange);
        for (String version : List.of("HTTP/1.0", "HTTP/1.1")) {
            String wire = peer.exchange(version, target, range);
            assertTrue(wire.startsWith(version + " " + status + " "), wire);
            int end = wire.indexOf("\r\n\r\n");
            assertTrue(end > 0, wire);
            String[] lines = wire.substring(0, end).split("\r\n");
            Headers.Builder fields = new Headers.Builder();
            for (int i = 1; i < lines.length; i++) {
                fields.add(lines[i]);
            }
            assertEquals(expectedField, fields.build().values(HttpHeaderNames.CONTENT_RANGE));
            assertEquals(expectedBody, wire.substring(end + 4));
        }

        Http2Stream stream = peer.request(connection, target, range);
        Headers fields = stream.takeHeaders();
        assertEquals(Integer.toString(status), fields.get(":status"));
        assertEquals(expectedField, fields.values(HttpHeaderNames.CONTENT_RANGE));
        try (BufferedSource body = Okio.buffer(stream.getSource())) {
            assertEquals(expectedBody, body.readUtf8());
        }
    }

    private static void assertNoPartialContent(Http2Stream stream, String scenario) throws IOException {
        try {
            String status = stream.takeHeaders().get(":status");
            assertNotEquals("206", status, () -> scenario + " produced invalid HTTP/2 " + status);
        } catch (StreamResetException rejected) {
            assertEquals(ErrorCode.CANCEL, rejected.errorCode);
        }
    }

    private static void assertHttp1Representation(Peer peer, String version, String range, String ifRange, boolean partial) throws IOException {
        ResponseDateObservation date = new ResponseDateObservation();
        String wire = peer.exchange(version, "/representation", range, ifRange);
        String status = partial ? " 206 " : " 200 ";
        assertTrue(wire.startsWith(version + status), wire);

        int end = wire.indexOf("\r\n\r\n");
        assertTrue(end > 0, wire);
        String[] lines = wire.substring(0, end).split("\r\n");
        Headers.Builder fields = new Headers.Builder();
        for (int i = 1; i < lines.length; i++) {
            fields.add(lines[i]);
        }
        assertRepresentation(fields.build(), wire.substring(end + 4), partial, ifRange, date);
    }

    private static void assertHttp2Representation(Peer peer, Http2Connection connection, String range, String ifRange, boolean partial) throws IOException {
        ResponseDateObservation date = new ResponseDateObservation();
        Http2Stream stream = peer.request(connection, "/representation", range, ifRange);
        Headers fields = stream.takeHeaders();
        assertEquals(partial ? "206" : "200", fields.get(":status"));
        try (BufferedSource body = Okio.buffer(stream.getSource())) {
            assertRepresentation(fields, body.readUtf8(), partial, ifRange, date);
        }
    }

    private static void assertRepresentation(Headers fields, String body, boolean partial, String ifRange, ResponseDateObservation date) {
        date.assertCurrentDate(fields.values(HttpHeaderNames.DATE));
        SHARED_METADATA.forEach((name, value) -> assertEquals(List.of(value), fields.values(name), name));
        boolean sendExtra = !partial || ifRange == null;
        EXTRA_METADATA.forEach((name, value) -> assertEquals(sendExtra ? List.of(value) : List.of(), fields.values(name), name));
        assertEquals(partial ? List.of(CONTENT_RANGE) : List.of(), fields.values(HttpHeaderNames.CONTENT_RANGE));
        String expected = partial ? PARTIAL : FULL;
        assertEquals(List.of(Integer.toString(expected.length())), fields.values(HttpHeaderNames.CONTENT_LENGTH));
        assertEquals(expected, body);
    }

    @ParameterizedTest
    @ValueSource(strings = { "TCP", "TLSv1.2", "TLSv1.3" })
    public void http2OriginResetsOnlyTheSingleRangeResponseStream(String transport) throws Exception {
        try (Peer peer = new Peer(transport); Http2Connection connection = peer.http2()) {
            assertMultipart(peer.request(connection, "/buffered", MULTI_RANGE), BODY);
            for (String range : SINGLE_RANGES) {
                assertReset(peer.request(connection, "/buffered", range), range);
            }
            assertReset(peer.request(connection, "/streaming", "bytes=2-4"), "bytes=2-4");
            assertReset(peer.request(connection, "/buffered", ZERO_SUFFIXES), ZERO_SUFFIXES);
            assertMultipart(peer.request(connection, "/buffered", MIXED_SUFFIX), BODY);
            assertMultipart(peer.request(connection, "/streaming", MULTI_RANGE), BODY);
            assertMultipart(peer.request(connection, "/buffered", "exampleunit=1.2-4.3,11.2-14.3"), EXTENSION);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "TCP", "TLSv1.2", "TLSv1.3" })
    public void invalidPartialBodiesCannotCompleteOnHttp1(String transport) throws Exception {
        try (Peer peer = new Peer(transport)) {
            String valid = peer.exchange("HTTP/1.1", "/range-body/valid-stream", MULTI_RANGE);
            assertTrue(valid.endsWith("\r\n0\r\n\r\n"), valid);
            for (String kind : List.of("single-short-stream", "missing-part-range-stream", "short-part-stream", "long-part-stream", "missing-close-stream", "bad-gzip-stream", "truncated-gzip-stream")) {
                String range = kind.startsWith("single-") ? RANGE : MULTI_RANGE;
                String wire = peer.exchange("HTTP/1.1", "/range-body/" + kind, range);
                assertFalse(wire.endsWith("\r\n0\r\n\r\n"), kind + ": " + wire);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "TCP", "TLSv1.2", "TLSv1.3" })
    public void invalidPartialBodiesResetOnlyTheirHttp2Streams(String transport) throws Exception {
        try (Peer peer = new Peer(transport); Http2Connection connection = peer.http2()) {
            for (String kind : List.of("single-short-stream", "missing-part-range-stream", "short-part-stream", "long-part-stream", "missing-close-stream", "bad-gzip-stream", "truncated-gzip-stream", "bad-gzip-buffered")) {
                String range = kind.startsWith("single-") ? RANGE : MULTI_RANGE;
                Http2Stream stream = peer.request(connection, "/range-body/" + kind, range);
                StreamResetException failure = assertThrows(StreamResetException.class, () -> {
                    stream.takeHeaders();
                    try (BufferedSource body = Okio.buffer(stream.getSource())) {
                        body.readByteArray();
                    }
                }, kind);
                assertEquals(ErrorCode.CANCEL, failure.errorCode, kind);
            }

            for (String field : List.of("gzip", "deflate")) {
                byte[] coded = encodeBody(BODY, HttpBodyCoding.fromToken(field));
                for (String form : List.of("buffered", "stream")) {
                    Http2Stream stream = peer.request(connection, "/range-body/valid-" + field + "-" + form, MULTI_RANGE);
                    Headers headers = stream.takeHeaders();
                    assertEquals("206", headers.get(":status"));
                    assertEquals(field, headers.get("content-encoding"));
                    try (BufferedSource body = Okio.buffer(stream.getSource())) {
                        assertArrayEquals(coded, body.readByteArray());
                    }
                }
            }
        }
    }

    private static byte[] encodeBody(String body, HttpBodyCoding coding) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (var output = HttpBodyCodingEncoder.wrap(bytes, coding)) {
            output.write(body.getBytes(StandardCharsets.US_ASCII));
        }
        return bytes.toByteArray();
    }

    private static void assertMultipart(Http2Stream stream, String expectedBody) throws IOException {
        Headers headers = stream.takeHeaders();
        assertEquals("206", headers.get(":status"));
        assertEquals(CONTENT_TYPE, headers.get("content-type"));
        assertNull(headers.get("content-range"));
        try (BufferedSource body = Okio.buffer(stream.getSource())) {
            assertEquals(expectedBody, body.readUtf8());
        }
    }

    private static void assertReset(Http2Stream stream, String range) {
        StreamResetException failure = assertThrows(StreamResetException.class, stream::takeHeaders, "expected a stream reset for " + range);
        assertEquals(ErrorCode.CANCEL, failure.errorCode);
    }

    private static final class RangeCondition {
        private final String range;
        private final String ifRange;

        private RangeCondition(String range, String ifRange) {
            this.range = range;
            this.ifRange = ifRange;
        }

        @Override
        public String toString() {
            return "Range=" + this.range + ", If-Range=" + this.ifRange;
        }

        public String getRange() {
            return this.range;
        }

        public String getIfRange() {
            return this.ifRange;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof RangeCondition other
                && java.util.Objects.equals(this.range, other.range)
                && java.util.Objects.equals(this.ifRange, other.ifRange);
        }

        @Override
        public int hashCode() {
            int hash = java.util.Objects.hashCode(this.range);
            hash = 31 * hash + java.util.Objects.hashCode(this.ifRange);
            return hash;
        }
    }

    private static final class Peer implements AutoCloseable {
        private final NetaHttpServer server = new NetaHttpServer();
        private final String         transport;
        private final boolean        secure;
        private final NetListen      listener;

        private Peer(String transport) throws Exception {
            this.transport = transport;
            this.secure = !StringUtils.equals("TCP", transport);
            if (this.secure) {
                SslConfig config = new SslConfig();
                config.setSslContext(tls.server);
                config.setProtocols(new String[] { transport });
                this.server.ssl(config);
            }

            this.server.addServlet("/unconditional", new HttpServlet() {
                @Override
                protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                    SHARED_METADATA.forEach(response::setHeader);
                    EXTRA_METADATA.forEach(response::setHeader);
                    sendSingleRange(response);
                }
            });
            this.server.addServlet("/without-last-modified", new HttpServlet() {
                @Override
                protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                    SHARED_METADATA.forEach(response::setHeader);
                    sendSingleRange(response);
                }
            });
            this.server.addServlet("/leap-second", new HttpServlet() {
                @Override
                protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                    SHARED_METADATA.forEach(response::setHeader);
                    response.setHeader(HttpHeaderNames.LAST_MODIFIED, LEAP_SECOND);
                    sendSingleRange(response);
                }
            });
            this.server.addServlet("/representation", new HttpServlet() {
                @Override
                protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                    String range = request.getHeader(HttpHeaderNames.RANGE);
                    String ifRange = request.getHeader(HttpHeaderNames.IF_RANGE);
                    boolean requestsRange = StringUtils.equals(range, RANGE) || StringUtils.equals(range, SPACED_RANGE);
                    boolean partial = requestsRange && (ifRange == null || StringUtils.equals(ifRange, TAG) || CURRENT_DATES.contains(ifRange));
                    SHARED_METADATA.forEach(response::setHeader);
                    if (!partial || ifRange == null) {
                        EXTRA_METADATA.forEach(response::setHeader);
                    }
                    if (partial) {
                        sendSingleRange(response);
                    } else {
                        response.write(FULL);
                    }
                }
            });
            HttpServlet rangeResource = new HttpServlet() {
                @Override
                protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                    String range = request.getHeader(HttpHeaderNames.RANGE);
                    if (StringUtils.equals("items=20-", range)) {
                        response.setHeader(HttpHeaderNames.CONTENT_RANGE, "items */3");
                    } else if (StringUtils.equals(OUTSIDE_RANGE, range) || StringUtils.equals("bytes=" + LARGE_LENGTH + "-", range)) {
                        String field = switch (request.getRequestURI()) {
                            case "/resource-range/empty" -> "bytes */0";
                            case "/resource-range/large" -> "bytes */" + LARGE_LENGTH;
                            case "/resource-range/omit" -> null;
                            case "/resource-range/unknown-length" -> "bytes */*";
                            case "/resource-range/signed-length" -> "bytes */-1";
                            case "/resource-range/separator" -> "bytes  */10";
                            case "/resource-range/bounds" -> "bytes 1-10/10";
                            default -> "ByTeS */10";
                        };
                        if (field != null) {
                            response.setHeader(HttpHeaderNames.CONTENT_RANGE, field);
                        }
                    } else {
                        response.write(FULL);
                        return;
                    }
                    response.setStatus(416);
                    response.write(RANGE_ERROR);
                }
            };
            this.server.addServlet("/resource-range", rangeResource);
            this.server.addServlet("/resource-range/*", rangeResource);
            this.server.addServlet("/range-body/*", new HttpServlet() {
                @Override
                protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                    String path = request.getRequestURI();
                    String kind = path.substring(path.lastIndexOf('/') + 1);
                    response.setStatus(206);
                    if (kind.startsWith("single-")) {
                        response.setHeader(HttpHeaderNames.CONTENT_RANGE, CONTENT_RANGE);
                        response.startStreaming();
                        response.write("23");
                        return;
                    }

                    response.setContentType(CONTENT_TYPE);
                    String mime = switch (kind) {
                        case "missing-part-range-stream" -> BODY.replace("Content-Range: " + CONTENT_RANGE + "\r\n", "");
                        case "short-part-stream", "bad-gzip-stream", "bad-gzip-buffered" -> BODY.replace("\r\n234\r\n", "\r\n23\r\n");
                        case "long-part-stream" -> BODY.replace("\r\n234\r\n", "\r\n2345\r\n");
                        case "missing-close-stream" -> BODY.replace("--ranges--\r\n", "");
                        default -> BODY;
                    };

                    byte[] bytes = mime.getBytes(StandardCharsets.US_ASCII);
                    String codingField = kind.contains("gzip") ? "gzip" : kind.contains("deflate") ? "deflate" : null;
                    if (codingField != null) {
                        response.setHeader(HttpHeaderNames.CONTENT_ENCODING, codingField);
                        bytes = encodeBody(mime, HttpBodyCoding.fromToken(codingField));
                        if (kind.startsWith("truncated-")) {
                            bytes = Arrays.copyOf(bytes, bytes.length - 4);
                        }
                    }
                    if (kind.endsWith("-stream")) {
                        response.startStreaming();
                    }
                    int split = bytes.length / 2;
                    response.write(bytes, 0, split);
                    response.write(bytes, split, bytes.length - split);
                }
            });
            this.server.addServlet("/*", new HttpServlet() {
                @Override
                protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                    response.setStatus(206);
                    response.setContentType(CONTENT_TYPE);
                    if (StringUtils.equals("/streaming", request.getRequestURI())) {
                        response.startStreaming();
                    }

                    String range = request.getHeader("Range");
                    response.write(StringUtils.startsWith(range, "exampleunit=") ? EXTENSION : BODY);
                }
            });
            this.listener = ServletTestTransport.start(this.server, this.secure);
        }

        private static void sendSingleRange(ServletResponse response) throws IOException {
            response.setStatus(206);
            response.setHeader(HttpHeaderNames.CONTENT_RANGE, CONTENT_RANGE);
            response.write(PARTIAL);
        }

        private String exchange(String version, String path, String range) throws IOException {
            return exchange(version, path, range, null);
        }

        private String exchange(String version, String path, String range, String ifRange) throws IOException {
            try (Socket socket = this.connect("http/1.1")) {
                StringBuilder request = new StringBuilder("GET ").append(path).append(' ').append(version).append("\r\nHost: localhost\r\nConnection: close\r\n");
                if (range != null) {
                    request.append("Range: ").append(range).append("\r\n");
                }
                if (ifRange != null) {
                    request.append("If-Range: ").append(ifRange).append("\r\n");
                }
                socket.getOutputStream().write(request.append("\r\n").toString().getBytes(StandardCharsets.US_ASCII));
                socket.getOutputStream().flush();
                return new String(socket.getInputStream().readAllBytes(), StandardCharsets.US_ASCII);
            }
        }

        private Socket connect(String protocol) throws IOException {
            Socket socket = this.secure ? tls.client.getSocketFactory().createSocket() : new Socket();
            try {
                socket.connect(new InetSocketAddress("localhost", this.listener.getListenPort()), 5000);
                socket.setSoTimeout(5000);
                if (socket instanceof SSLSocket encrypted) {
                    SSLParameters parameters = encrypted.getSSLParameters();
                    parameters.setProtocols(new String[] { this.transport });
                    parameters.setApplicationProtocols(new String[] { protocol });
                    parameters.setEndpointIdentificationAlgorithm("HTTPS");
                    encrypted.setSSLParameters(parameters);
                    encrypted.startHandshake();
                    assertEquals(protocol, encrypted.getApplicationProtocol());
                    assertEquals(this.transport, encrypted.getSession().getProtocol());
                }
                return socket;
            } catch (IOException | RuntimeException | Error failure) {
                closeFailedSocket(socket, failure);
                throw failure;
            }
        }

        private Http2Connection http2() throws IOException {
            Socket socket = this.connect("h2");
            try {
                socket.setSoTimeout(0);
                Http2Connection connection = new Http2Connection.Builder(true, TaskRunner.INSTANCE).socket(socket, "localhost").build();
                connection.start();
                return connection;
            } catch (IOException | RuntimeException | Error failure) {
                closeFailedSocket(socket, failure);
                throw failure;
            }
        }

        private Http2Stream request(Http2Connection connection, String path, String range) throws IOException {
            return request(connection, path, range, null);
        }

        private Http2Stream request(Http2Connection connection, String path, String range, String ifRange) throws IOException {
            List<Header> headers = new ArrayList<>(List.of(new Header(":method", "GET"), new Header(":scheme", this.secure ? "https" : "http"), new Header(":authority", "localhost:" + this.listener.getListenPort()), new Header(":path", path)));
            if (range != null) {
                headers.add(new Header(HttpHeaderNames.RANGE, range));
            }
            if (ifRange != null) {
                headers.add(new Header(HttpHeaderNames.IF_RANGE, ifRange));
            }
            Http2Stream stream = connection.newStream(headers, false);
            stream.readTimeout().timeout(5, TimeUnit.SECONDS);
            connection.flush();
            return stream;
        }

        private static void closeFailedSocket(Socket socket, Throwable cause) {
            try {
                socket.close();
            } catch (IOException failure) {
                cause.addSuppressed(failure);
            }
        }

        @Override
        public void close() {
            this.server.stop();
        }
    }
}
