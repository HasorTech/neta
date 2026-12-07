/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.real;
import java.io.*;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Function;
import java.util.zip.DeflaterOutputStream;
import java.util.zip.GZIPOutputStream;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.codec.http.HttpVersion;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.http.client.HttpClientConfig;
import net.hasor.neta.http.client.HttpClientResponse;
import net.hasor.neta.http.client.NetaHttpClient;
import net.hasor.nhttp.client.HttpClient;
import net.hasor.nhttp.client.HttpRangeBody;
import net.hasor.nhttp.client.HttpVersionPolicy;
import net.hasor.nhttp.client.Response;
import net.hasor.nhttp.request.Request;
import org.eclipse.jetty.alpn.server.ALPNServerConnectionFactory;
import org.eclipse.jetty.http2.server.HTTP2CServerConnectionFactory;
import org.eclipse.jetty.http2.server.HTTP2ServerConnectionFactory;
import org.eclipse.jetty.server.*;
import org.eclipse.jetty.server.handler.AbstractHandler;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

public class NhttpPartialContentInteropTest {
    private static final String             BOUNDARY       = "range_marker";
    private static final String             MIME_TYPE      = "MuLtIpArT/ByTeRaNgEs; bOuNdArY=\"" + BOUNDARY + "\"";
    private static final String             CHAR_TYPE      = "text/plain";
    private static final String             BYTE_REQUEST   = "bytes=2-4";
    private static final String             MULTI_REQUEST  = "bytes=0-1,4-5,7-9,100-101";
    private static final String             FIRST_RANGE    = "bytes 7-9/10";
    private static final String             SECOND_RANGE   = "bytes 0-1/00010";
    private static final String             EXAMPLE_RANGE  = "exampleunit 1.2-4.3/25";
    private static final String             SELECTED_PATH  = "/selected-representation";
    private static final String             SELECTED_TAG   = "\"selected-v1\"";
    private static final String             SELECTED_MULTI = "bytes=0-1,7-9";
    private static final byte[]             SELECTED       = { 0x14, (byte) 0xff, 0, (byte) 0x8a, 0x2f, 0x6b, (byte) 0x80, 0x12, 0x1a, (byte) 0xe1 };
    private static final String             OPEN           = "--" + BOUNDARY + "\r\n";
    private static final String             CLOSE          = "--" + BOUNDARY + "--\r\n";
    private static final List<WireResponse> INVALID        = List.of(single("missing", BYTE_REQUEST, List.of(), "234"), single("duplicate", BYTE_REQUEST, List.of("bytes 2-4/10", "bytes 2-4/10"), "234"), single("unsatisfied", BYTE_REQUEST, List.of("bytes */10"), "234"), single("short", BYTE_REQUEST, List.of("bytes 2-4/10"), "23"), single("long", BYTE_REQUEST, List.of("bytes 2-4/10"), "2345"), multipart("top-level-range", MULTI_REQUEST, List.of(FIRST_RANGE), part(FIRST_RANGE, "7\r\n") + CLOSE),
            multipart("missing-part-range", MULTI_REQUEST, List.of(), OPEN + "Content-Type: text/plain\r\n\r\nabc\r\n" + CLOSE), multipart("duplicate-part-range", MULTI_REQUEST, List.of(), OPEN + "Content-Range: " + FIRST_RANGE + "\r\ncOnTeNt-RaNgE: " + FIRST_RANGE + "\r\n\r\nabc\r\n" + CLOSE), multipart("short-part", MULTI_REQUEST, List.of(), part(FIRST_RANGE, "ab") + CLOSE), multipart("long-part", MULTI_REQUEST, List.of(), part(FIRST_RANGE, "abcd") + CLOSE), multipart("discordant-complete-length", MULTI_REQUEST, List.of(), part(FIRST_RANGE, "7\r\n") + part("bytes 0-1/11", "01") + CLOSE),
            multipart("missing-end", MULTI_REQUEST, List.of(), part(FIRST_RANGE, "abc")), multipart("no-parts", MULTI_REQUEST, List.of(), CLOSE), new WireResponse("invalid-gzip", MULTI_REQUEST, MIME_TYPE, List.of(), "gzip", ascii("invalid gzip envelope")));
    private static       SSLContext         serverTls;
    private static       SSLContext         clientTls;

    @BeforeAll
    public static void loadPinnedCertificate() throws Exception {
        X509Certificate[] chain;
        PrivateKey key;
        try (InputStream cert = NhttpPartialContentInteropTest.class.getResourceAsStream("/ssl/interop-localhost.crt"); InputStream pem = NhttpPartialContentInteropTest.class.getResourceAsStream("/ssl/interop-localhost.key")) {
            chain = new X509Certificate[] { (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(cert) };
            String text = new String(pem.readAllBytes(), StandardCharsets.US_ASCII);
            String body = text.replace("-----BEGIN PRIVATE KEY-----", "").replace("-----END PRIVATE KEY-----", "");
            key = KeyFactory.getInstance("RSA").generatePrivate(new PKCS8EncodedKeySpec(Base64.getMimeDecoder().decode(body)));
        }

        char[] password = "test-only".toCharArray();
        KeyStore keys = KeyStore.getInstance("PKCS12");
        keys.load(null, password);
        keys.setKeyEntry("localhost", key, password, chain);
        KeyManagerFactory km = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        km.init(keys, password);
        KeyStore trust = KeyStore.getInstance("PKCS12");
        trust.load(null, null);
        trust.setCertificateEntry("localhost", chain[0]);
        TrustManagerFactory tm = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tm.init(trust);
        serverTls = SSLContext.getInstance("TLS");
        serverTls.init(km.getKeyManagers(), tm.getTrustManagers(), null);
        clientTls = SSLContext.getInstance("TLS");
        clientTls.init(null, tm.getTrustManagers(), null);
    }

    @ParameterizedTest
    @CsvSource({ "false,TCP", "true,TCP", "false,TLSv1.2", "true,TLSv1.2", "false,TLSv1.3", "true,TLSv1.3" })
    @Timeout(60)
    public void readsActualPartsAndKeepsTheOriginalResponse(boolean h2, String transport) throws Exception {
        List<ExpectedResponse> expected = acceptedResponses();
        List<WireResponse> fixtures = expected.stream().map(item -> item.wire).toList();
        HttpVersion version = h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1;
        try (Peer peer = new Peer(h2, transport, fixtures); HttpClient current = current(h2, transport); NetaHttpClient legacy = legacy(h2, transport)) {
            for (ExpectedResponse item : expected) {
                Request request = peer.request(item.wire);
                assertPartial(item, version, new ObservedResponse(current.newCall(request).execute()));
                assertPartial(item, version, new ObservedResponse(current.newCall(request).executeAsync().get(4, TimeUnit.SECONDS)));
                assertPartial(item, version, new ObservedResponse(legacy.execute(request)));
                assertPartial(item, version, new ObservedResponse(legacy.executeAsync(request).get(4, TimeUnit.SECONDS)));
            }

            Request healthy = new Request.Builder().url(peer.url("/healthy")).get().build();
            assertNull(current.newCall(healthy).execute().partialResponse());
            assertNull(legacy.executeAsync(healthy).get(4, TimeUnit.SECONDS).partialResponse());
        }
    }

    @ParameterizedTest
    @CsvSource({ "false,TCP", "true,TCP", "false,TLSv1.2", "true,TLSv1.2", "false,TLSv1.3", "true,TLSv1.3" })
    @Timeout(30)
    public void ifRangePartsMatchThePreviouslyReadRepresentation(boolean h2, String transport) throws Exception {
        HttpVersion version = h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1;
        try (Peer peer = new Peer(h2, transport, List.of()); HttpClient current = current(h2, transport); NetaHttpClient legacy = legacy(h2, transport)) {
            String url = peer.url(SELECTED_PATH);
            Request fetch = new Request.Builder().url(url).get().build();
            List<ObservedResponse> originals = exchanges(current, legacy, fetch);
            for (ObservedResponse original : originals) {
                assertEquals(version, original.version);
                assertEquals(200, original.status);
                assertEquals(SELECTED_TAG, original.header.apply("ETag"));
                assertEquals("bytes", original.header.apply("Accept-Ranges"));
                assertNull(original.partial);
                assertArrayEquals(SELECTED, original.body);
            }

            for (String range : List.of(BYTE_REQUEST, SELECTED_MULTI)) {
                boolean multipart = StringUtils.equals(SELECTED_MULTI, range);
                Request matching = new Request.Builder().url(url).header("Range", range).header("If-Range", originals.get(0).header.apply("ETag")).get().build();
                List<ObservedResponse> results = exchanges(current, legacy, matching);
                for (int i = 0; i < results.size(); i++) {
                    ObservedResponse result = results.get(i);
                    ObservedResponse full = originals.get(i);
                    assertEquals(206, result.status);
                    assertEquals(version, result.version);
                    assertEquals(full.header.apply("ETag"), result.header.apply("ETag"));
                    assertNotNull(result.partial);
                    assertEquals(multipart, result.partial.multipart());
                    if (multipart) {
                        assertNull(result.header.apply("Content-Range"));
                        assertEquals(2, result.partial.parts().size());
                        assertRangeBytes(full.body, result.partial.parts().get(0), 7, 9);
                        assertRangeBytes(full.body, result.partial.parts().get(1), 0, 1);
                    } else {
                        assertEquals("bytes 2-4/10", result.header.apply("Content-Range"));
                        assertEquals(1, result.partial.parts().size());
                        assertRangeBytes(full.body, result.partial.parts().get(0), 2, 4);
                    }
                }
            }

            Request stale = new Request.Builder().url(url).header("Range", BYTE_REQUEST).header("If-Range", "\"selected-v0\"").get().build();
            for (ObservedResponse result : exchanges(current, legacy, stale)) {
                assertEquals(200, result.status);
                assertEquals(SELECTED_TAG, result.header.apply("ETag"));
                assertEquals("bytes", result.header.apply("Accept-Ranges"));
                assertNull(result.header.apply("Content-Range"));
                assertNull(result.partial);
                assertArrayEquals(originals.get(0).body, result.body);
            }

            Request unsupported = new Request.Builder().url(peer.url("/healthy")).header("Range", BYTE_REQUEST).get().build();
            for (ObservedResponse result : exchanges(current, legacy, unsupported)) {
                assertEquals(version, result.version);
                assertEquals(200, result.status);
                assertEquals("none", result.header.apply("Accept-Ranges"));
                assertNull(result.partial);
                assertArrayEquals(ascii("healthy"), result.body);
            }
        }
    }

    private static List<ObservedResponse> exchanges(HttpClient current, NetaHttpClient legacy, Request request) throws Exception {
        return List.of(new ObservedResponse(current.newCall(request).execute()), new ObservedResponse(current.newCall(request).executeAsync().get(4, TimeUnit.SECONDS)), new ObservedResponse(legacy.execute(request)), new ObservedResponse(legacy.executeAsync(request).get(4, TimeUnit.SECONDS)));
    }

    private static void assertRangeBytes(byte[] original, HttpRangeBody.Part part, int first, int last) {
        assertEquals(Integer.toString(first), part.firstByte());
        assertEquals(Integer.toString(last), part.lastByte());
        assertEquals(Integer.toString(original.length), part.completeLength());
        assertArrayEquals(Arrays.copyOfRange(original, first, last + 1), part.bodyBytes());
    }

    private static List<ExpectedResponse> acceptedResponses() throws IOException {
        String first = "9223372036854775808";
        String last = "9223372036854775810";
        String large = "ByTeS " + first + "-" + last + "/*";
        WireResponse single = single("single", "ByTeS=" + first + "-" + last, List.of(large), "abc");
        WireResponse unknown = single("unknown-single", "exampleunit=1.2-4.3", List.of(EXAMPLE_RANGE), "extension data");

        // Serve the last satisfiable range first, omitting both a valid and an unsatisfiable requested range.
        String mime = "preamble\r\n" + part(FIRST_RANGE, "7\r\n") + part(SECOND_RANGE, "01") + CLOSE + "epilogue";
        byte[] mimeBytes = ascii(mime);
        ExpectedPart highPart = new ExpectedPart(FIRST_RANGE, "7", "9", "10", ascii("7\r\n"));
        ExpectedPart lowPart = new ExpectedPart(SECOND_RANGE, "0", "1", "00010", ascii("01"));
        WireResponse ordered = multipart("reordered", MULTI_REQUEST, List.of(), mime);
        byte[] compressed = gzip(mimeBytes);
        WireResponse compressedMime = new WireResponse("gzip-multipart", MULTI_REQUEST, MIME_TYPE, List.of(), "x-gzip", compressed);
        WireResponse layeredMime = new WireResponse("layered-multipart", MULTI_REQUEST, MIME_TYPE, List.of(), "gzip, deflate", deflate(compressed));
        int split = mimeBytes.length / 2;
        byte[] firstMember = gzip(Arrays.copyOf(mimeBytes, split));
        byte[] secondMember = gzip(Arrays.copyOfRange(mimeBytes, split, mimeBytes.length));
        byte[] members = Arrays.copyOf(firstMember, firstMember.length + secondMember.length);
        System.arraycopy(secondMember, 0, members, firstMember.length, secondMember.length);
        WireResponse concatenatedMime = new WireResponse("gzip-members", MULTI_REQUEST, MIME_TYPE, List.of(), "gzip", members);

        String subset = "bytes 0-2/10";
        WireResponse onePart = multipart("one-satisfiable", "bytes=0-2,100-101", List.of(), part(subset, "012") + CLOSE);
        WireResponse unknownPart = multipart("unknown-part", "exampleunit=1.2-4.3,11.2-14.3", List.of(), part(EXAMPLE_RANGE, "part data") + CLOSE);

        byte[] encoded = gzip(ascii("The range refers to the selected content-coded representation."));
        byte[] encodedPrefix = Arrays.copyOf(encoded, 9);
        String compressedRange = "bytes 0-8/" + encoded.length;
        WireResponse encodedSingle = new WireResponse("encoded-single", "bytes=0-8", CHAR_TYPE, List.of(compressedRange), "gzip", encodedPrefix);
        return List.of(new ExpectedResponse(single, false, single.body, List.of(new ExpectedPart(large, first, last, null, ascii("abc")))), new ExpectedResponse(unknown, false, unknown.body, List.of(new ExpectedPart(EXAMPLE_RANGE, null, null, null, ascii("extension data")))), new ExpectedResponse(ordered, true, ordered.body, List.of(highPart, lowPart)), new ExpectedResponse(compressedMime, true, mimeBytes, List.of(highPart, lowPart)), new ExpectedResponse(layeredMime, true, mimeBytes, List.of(highPart, lowPart)),
                new ExpectedResponse(concatenatedMime, true, mimeBytes, List.of(highPart, lowPart)), new ExpectedResponse(onePart, true, onePart.body, List.of(new ExpectedPart(subset, "0", "2", "10", ascii("012")))), new ExpectedResponse(unknownPart, true, unknownPart.body, List.of(new ExpectedPart(EXAMPLE_RANGE, null, null, null, ascii("part data")))), new ExpectedResponse(encodedSingle, false, encodedPrefix, List.of(new ExpectedPart(compressedRange, "0", "8", Integer.toString(encoded.length), encodedPrefix))));
    }

    private static void assertPartial(ExpectedResponse expected, HttpVersion version, ObservedResponse actual) {
        WireResponse wire = expected.wire;
        assertEquals(206, actual.status, wire.path);
        assertEquals(version, actual.version, wire.path);
        assertEquals(wire.contentType, actual.header.apply("Content-Type"), wire.path);
        assertEquals(wire.contentEncoding, actual.header.apply("Content-Encoding"), wire.path);
        assertEquals(wire.ranges.isEmpty() ? null : wire.ranges.get(0), actual.header.apply("Content-Range"), wire.path);
        assertArrayEquals(wire.body, actual.body, wire.path);

        HttpRangeBody partial = actual.partial;
        assertNotNull(partial, wire.path);
        assertEquals(expected.multipart, partial.multipart(), wire.path);
        assertEquals(expected.parts.size(), partial.parts().size(), wire.path);
        for (int index = 0; index < expected.parts.size(); index++) {
            ExpectedPart part = expected.parts.get(index);
            HttpRangeBody.Part observed = partial.parts().get(index);
            assertEquals(part.range, observed.contentRange(), wire.path);
            assertTrue(StringUtils.equalsIgnoreCase(StringUtils.substringBefore(part.range, " "), observed.rangeUnit()), wire.path);
            assertEquals(part.first, observed.firstByte(), wire.path);
            assertEquals(part.last, observed.lastByte(), wire.path);
            assertEquals(part.complete, observed.completeLength(), wire.path);
            assertEquals(part.body.length, observed.length(), wire.path);
            int start = observed.bodyOffset();
            assertTrue(start >= 0 && start + observed.length() <= expected.inspectedBody.length, wire.path);
            assertArrayEquals(part.body, Arrays.copyOfRange(expected.inspectedBody, start, start + observed.length()), wire.path);
            byte[] read = observed.bodyBytes();
            assertArrayEquals(part.body, read, wire.path);
            read[0] ^= 1;
            assertArrayEquals(part.body, observed.bodyBytes(), wire.path);
        }
    }

    @ParameterizedTest
    @CsvSource({ "false,TCP", "true,TCP", "false,TLSv1.2", "true,TLSv1.2", "false,TLSv1.3", "true,TLSv1.3" })
    @Timeout(90)
    public void malformedPartialResponsesFailBothClientCompletionPaths(boolean h2, String transport) throws Exception {
        byte[] member = gzip(ascii(part(FIRST_RANGE, "abc") + CLOSE));
        byte[] trailingBytes = Arrays.copyOf(member, member.length + 1);
        trailingBytes[member.length] = '!';
        List<WireResponse> invalid = new ArrayList<>(INVALID);
        invalid.add(new WireResponse("gzip-trailing-bytes", MULTI_REQUEST, MIME_TYPE, List.of(), "gzip", trailingBytes));

        try (Peer peer = new Peer(h2, transport, invalid); HttpClient current = current(h2, transport); NetaHttpClient legacy = legacy(h2, transport)) {
            for (WireResponse response : invalid) {
                Request request = peer.request(response);
                assertInspectionRejected(assertThrows(IOException.class, () -> current.newCall(request).execute(), response.path), response.path);
                assertAsyncInspectionRejected(current.newCall(request).executeAsync(), response.path);
                assertInspectionRejected(assertThrows(IOException.class, () -> legacy.execute(request), response.path), response.path);
                assertAsyncInspectionRejected(legacy.executeAsync(request), response.path);
            }

            Request healthy = new Request.Builder().url(peer.url("/healthy")).get().build();
            assertEquals("healthy", current.newCall(healthy).execute().bodyText());
            assertEquals("healthy", legacy.executeAsync(healthy).get(4, TimeUnit.SECONDS).bodyText());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @Timeout(30)
    public void boundsDecodedMultipartSizeForBothClients(boolean h2) throws Exception {
        int limit = 256;
        byte[] decoded = ascii(part("bytes 0-4095/4096", "a".repeat(4096)) + CLOSE);
        byte[] compressed = gzip(decoded);
        assertTrue(compressed.length < limit && decoded.length > limit, "only the decoded body crosses the limit");
        WireResponse expansion = new WireResponse("decoded-limit", "bytes=0-4095,9000-9999", MIME_TYPE, List.of(), "gzip", compressed);

        try (Peer peer = new Peer(h2, "TCP", List.of(expansion)); HttpClient current = current(h2, "TCP", limit); NetaHttpClient legacy = legacy(h2, "TCP", limit)) {
            Request request = peer.request(expansion);
            assertDecodedLimit(asyncFailure(current.newCall(request).executeAsync(), expansion.path));
            assertDecodedLimit(asyncFailure(legacy.executeAsync(request), expansion.path));

            Request healthy = new Request.Builder().url(peer.url("/healthy")).get().build();
            assertEquals("healthy", current.newCall(healthy).execute().bodyText());
            assertEquals("healthy", legacy.execute(healthy).bodyText());
        }
    }

    private static void assertDecodedLimit(IOException failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            String message = cause.getMessage();
            if (StringUtils.containsIgnoreCase(message, "limit") || StringUtils.containsIgnoreCase(message, "exceed") || StringUtils.containsIgnoreCase(message, "too large")) {
                return;
            }
        }
        fail("expected failure for decoded multipart size, received " + failure);
    }

    @Test
    @Timeout(30)
    public void inspectsResidualHttp1TransferCodingWithoutRewritingTheResponse() throws Exception {
        String range = "bytes 0-2/10";
        byte[] mime = ascii(part(range, "012") + CLOSE);
        WireResponse response = new WireResponse("transfer-coded", "bytes=0-2,100-101", MIME_TYPE, List.of(), null, gzip(mime));
        ExpectedResponse expected = new ExpectedResponse(response, true, mime, List.of(new ExpectedPart(range, "0", "2", "10", ascii("012"))));
        exchangeWithRawPeer(expected, HttpVersion.HTTP_1_1, "gzip");
    }

    @Test
    @Timeout(30)
    public void bothClientsReadAnHttp10PartialResponse() throws Exception {
        String range = "bytes 2-4/10";
        WireResponse response = single("http10-response", BYTE_REQUEST, List.of(range), "234");
        ExpectedResponse expected = new ExpectedResponse(response, false, response.body, List.of(new ExpectedPart(range, "2", "4", "10", response.body)));
        exchangeWithRawPeer(expected, HttpVersion.HTTP_1_0, null);
    }

    @Test
    @Timeout(30)
    public void http10PartialResponseAcceptsGzipAliasAndOrderedContentCodings() throws Exception {
        String range = "bytes 0-2/10";
        byte[] mime = ascii(part(range, "012") + CLOSE);
        List<ExpectedPart> parts = List.of(new ExpectedPart(range, "0", "2", "10", ascii("012")));
        byte[] compressed = gzip(mime);

        WireResponse alias = new WireResponse("http10-gzip-alias", "bytes=0-2,100-101", MIME_TYPE, List.of(), "X-Gzip", compressed);
        exchangeWithRawPeer(new ExpectedResponse(alias, true, mime, parts), HttpVersion.HTTP_1_0, null);

        WireResponse layered = new WireResponse("http10-ordered-codings", "bytes=0-2,100-101", MIME_TYPE, List.of(), "gzip, DEFLATE", deflate(compressed));
        exchangeWithRawPeer(new ExpectedResponse(layered, true, mime, parts), HttpVersion.HTTP_1_0, null);
    }

    private static void exchangeWithRawPeer(ExpectedResponse expected, HttpVersion responseVersion, String transferCoding) throws Exception {
        WireResponse response = expected.wire;
        ExecutorService acceptor = Executors.newSingleThreadExecutor();

        try (ServerSocket listener = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1")); HttpClient current = current(false, "TCP"); NetaHttpClient legacy = legacy(false, "TCP")) {
            listener.setSoTimeout(5000);
            java.util.concurrent.Future<Void> peer = acceptor.submit(() -> {
                for (int i = 0; i < 4; i++) {
                    try (Socket socket = listener.accept()) {
                        socket.setSoTimeout(5000);
                        sendRawPartial(socket, response, responseVersion, transferCoding);
                    }
                }
                return null;
            });
            Request.Builder builder = new Request.Builder().url("http://127.0.0.1:" + listener.getLocalPort() + response.path).header("Range", response.requestedRange).get();
            if (transferCoding != null) {
                builder.header("TE", transferCoding).header("Connection", "TE");
            }
            Request request = builder.build();
            try {
                assertRawPartial(expected, responseVersion, transferCoding, new ObservedResponse(current.newCall(request).execute()));
                assertRawPartial(expected, responseVersion, transferCoding, new ObservedResponse(current.newCall(request).executeAsync().get(4, TimeUnit.SECONDS)));
                assertRawPartial(expected, responseVersion, transferCoding, new ObservedResponse(legacy.execute(request)));
                assertRawPartial(expected, responseVersion, transferCoding, new ObservedResponse(legacy.executeAsync(request).get(4, TimeUnit.SECONDS)));
                peer.get(5, TimeUnit.SECONDS);
            } catch (Throwable failure) {
                if (peer.isDone()) {
                    try {
                        peer.get();
                    } catch (ExecutionException peerFailure) {
                        failure.addSuppressed(peerFailure.getCause());
                    }
                }
                throw failure;
            }
        } finally {
            acceptor.shutdownNow();
            assertTrue(acceptor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private static void sendRawPartial(Socket socket, WireResponse response, HttpVersion responseVersion, String transferCoding) throws IOException {
        BufferedReader request = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
        assertEquals("GET " + response.path + " HTTP/1.1", request.readLine());
        String te = null;
        String range = null;
        boolean connectionTe = false;

        while (true) {
            String line = request.readLine();
            assertNotNull(line);
            if (line.isEmpty()) {
                break;
            }
            int colon = line.indexOf(':');
            assertTrue(colon > 0, line);
            String name = line.substring(0, colon);
            String value = StringUtils.trim(line.substring(colon + 1));
            if (StringUtils.equalsIgnoreCase("TE", name)) {
                te = value;
            } else if (StringUtils.equalsIgnoreCase("Range", name)) {
                range = value;
            } else if (StringUtils.equalsIgnoreCase("Connection", name)) {
                connectionTe |= Arrays.stream(value.split(",")).map(StringUtils::trim).anyMatch(token -> StringUtils.equalsIgnoreCase("TE", token));
            }
        }

        assertEquals(transferCoding, te);
        assertEquals(response.requestedRange, range);
        if (transferCoding != null) {
            assertTrue(connectionTe, "the TE field must be a connection option");
        }
        OutputStream wire = socket.getOutputStream();
        wire.write(ascii(responseVersion.text() + " 206 Partial Content\r\nContent-Type: " + response.contentType + "\r\nConnection: close\r\n"));
        for (String value : response.ranges) {
            wire.write(ascii("Content-Range: " + value + "\r\n"));
        }
        if (response.contentEncoding != null) {
            wire.write(ascii("Content-Encoding: " + response.contentEncoding + "\r\n"));
        }
        if (transferCoding == null) {
            wire.write(ascii("Content-Length: " + response.body.length + "\r\n\r\n"));
            wire.write(response.body);
        } else {
            wire.write(ascii("Transfer-Encoding: " + transferCoding + ", chunked\r\n\r\n"));
            int split = response.body.length / 2;
            sendChunk(wire, response.body, 0, split);
            sendChunk(wire, response.body, split, response.body.length - split);
            wire.write(ascii("0\r\n\r\n"));
        }
        wire.flush();
    }

    private static void sendChunk(OutputStream wire, byte[] bytes, int offset, int length) throws IOException {
        wire.write(ascii(Integer.toHexString(length) + "\r\n"));
        wire.write(bytes, offset, length);
        wire.write(ascii("\r\n"));
    }

    private static void assertRawPartial(ExpectedResponse expected, HttpVersion version, String transferCoding, ObservedResponse actual) {
        assertPartial(expected, version, actual);
        assertEquals(transferCoding, actual.header.apply("Transfer-Encoding"));
        assertEquals(transferCoding == null ? Integer.toString(expected.wire.body.length) : null, actual.header.apply("Content-Length"));
    }

    private static void assertAsyncInspectionRejected(Future<?> future, String path) {
        assertInspectionRejected(asyncFailure(future, path), path);
    }

    private static IOException asyncFailure(Future<?> future, String path) {
        // This wait expires before either client's read/call deadline.
        ExecutionException error = assertThrows(ExecutionException.class, () -> future.get(4, TimeUnit.SECONDS), path);
        return assertInstanceOf(IOException.class, error.getCause(), path);
    }

    private static void assertInspectionRejected(IOException error, String path) {
        for (Throwable cause = error; cause != null; cause = cause.getCause()) {
            String message = cause.getMessage();
            if (StringUtils.containsIgnoreCase(message, "content-range") || StringUtils.containsIgnoreCase(message, "multipart") || StringUtils.containsIgnoreCase(message, "206") || StringUtils.containsIgnoreCase(message, "invalid gzip body coding")) {
                return;
            }
        }
        fail(path + ": expected an invalid partial response error, received " + error);
    }

    private static HttpClient current(boolean h2, String transport) {
        return current(h2, transport, 1024 * 1024);
    }

    private static HttpClient current(boolean h2, String transport, int maxContentLength) {
        return HttpClient.newBuilder().ssl(clientSsl(transport)).versionPolicy(h2 ? HttpVersionPolicy.HTTP_2 : HttpVersionPolicy.HTTP_1_1).maxContentLength(maxContentLength).connectTimeout(5000).callTimeout(10000).readTimeout(8000).writeTimeout(5000).build();
    }

    private static NetaHttpClient legacy(boolean h2, String transport) {
        return legacy(h2, transport, 1024 * 1024);
    }

    private static NetaHttpClient legacy(boolean h2, String transport, int maxContentLength) {
        net.hasor.neta.http.client.HttpVersionPolicy version = h2 ? net.hasor.neta.http.client.HttpVersionPolicy.HTTP_2 : net.hasor.neta.http.client.HttpVersionPolicy.HTTP_1_1;
        return new NetaHttpClient(new HttpClientConfig().ssl(clientSsl(transport)).timeoutMillis(10000).maxContentLength(maxContentLength).versionPolicy(version));
    }

    private static SslConfig clientSsl(String transport) {
        SslConfig config = new SslConfig();
        config.setSslContext(clientTls);
        config.setProtocols(new String[] { StringUtils.equals("TCP", transport) ? "TLSv1.3" : transport });
        return config;
    }

    private static WireResponse single(String target, String request, List<String> ranges, String body) {
        return new WireResponse(target, request, CHAR_TYPE, ranges, null, ascii(body));
    }

    private static WireResponse multipart(String target, String request, List<String> ranges, String body) {
        return new WireResponse(target, request, MIME_TYPE, ranges, null, ascii(body));
    }

    private static String part(String range, String body) {
        return OPEN + "Content-Type: text/plain\r\nContent-Range: " + range + "\r\n\r\n" + body + "\r\n";
    }

    private static byte[] ascii(String text) {
        return text.getBytes(StandardCharsets.US_ASCII);
    }

    private static byte[] gzip(byte[] bytes) throws IOException {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        try (GZIPOutputStream gzip = new GZIPOutputStream(body)) {
            gzip.write(bytes);
        }
        return body.toByteArray();
    }

    private static byte[] deflate(byte[] bytes) throws IOException {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        try (DeflaterOutputStream deflate = new DeflaterOutputStream(body)) {
            deflate.write(bytes);
        }
        return body.toByteArray();
    }

    private static final class ExpectedPart {
        private final String range;
        private final String first;
        private final String last;
        private final String complete;
        private final byte[] body;

        private ExpectedPart(String range, String first, String last, String complete, byte[] body) {
            this.range = range;
            this.first = first;
            this.last = last;
            this.complete = complete;
            this.body = body;
        }

        public String getRange() {
            return this.range;
        }

        public String getFirst() {
            return this.first;
        }

        public String getLast() {
            return this.last;
        }

        public String getComplete() {
            return this.complete;
        }

        public byte[] getBody() {
            return this.body;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof ExpectedPart other
                && java.util.Objects.equals(this.range, other.range)
                && java.util.Objects.equals(this.first, other.first)
                && java.util.Objects.equals(this.last, other.last)
                && java.util.Objects.equals(this.complete, other.complete)
                && java.util.Objects.equals(this.body, other.body);
        }

        @Override
        public int hashCode() {
            int hash = java.util.Objects.hashCode(this.range);
            hash = 31 * hash + java.util.Objects.hashCode(this.first);
            hash = 31 * hash + java.util.Objects.hashCode(this.last);
            hash = 31 * hash + java.util.Objects.hashCode(this.complete);
            hash = 31 * hash + java.util.Objects.hashCode(this.body);
            return hash;
        }

        @Override
        public String toString() {
            return "ExpectedPart[range=" + this.range + ", first=" + this.first + ", last=" + this.last + ", complete=" + this.complete + ", body=" + this.body + "]";
        }
    }

    private static final class ExpectedResponse {
        private final WireResponse wire;
        private final boolean multipart;
        private final byte[] inspectedBody;
        private final List<ExpectedPart> parts;

        private ExpectedResponse(WireResponse wire, boolean multipart, byte[] inspectedBody, List<ExpectedPart> parts) {
            this.wire = wire;
            this.multipart = multipart;
            this.inspectedBody = inspectedBody;
            this.parts = parts;
        }

        public WireResponse getWire() {
            return this.wire;
        }

        public boolean isMultipart() {
            return this.multipart;
        }

        public byte[] getInspectedBody() {
            return this.inspectedBody;
        }

        public List<ExpectedPart> getParts() {
            return this.parts;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof ExpectedResponse other
                && java.util.Objects.equals(this.wire, other.wire)
                && this.multipart == other.multipart
                && java.util.Objects.equals(this.inspectedBody, other.inspectedBody)
                && java.util.Objects.equals(this.parts, other.parts);
        }

        @Override
        public int hashCode() {
            int hash = java.util.Objects.hashCode(this.wire);
            hash = 31 * hash + Boolean.hashCode(this.multipart);
            hash = 31 * hash + java.util.Objects.hashCode(this.inspectedBody);
            hash = 31 * hash + java.util.Objects.hashCode(this.parts);
            return hash;
        }

        @Override
        public String toString() {
            return "ExpectedResponse[wire=" + this.wire + ", multipart=" + this.multipart + ", inspectedBody=" + this.inspectedBody + ", parts=" + this.parts + "]";
        }
    }

    private static final class ObservedResponse {
        private final HttpVersion version;
        private final int status;
        private final Function<String, String> header;
        private final byte[] body;
        private final HttpRangeBody partial;

        private ObservedResponse(HttpVersion version, int status, Function<String, String> header, byte[] body, HttpRangeBody partial) {
            this.version = version;
            this.status = status;
            this.header = header;
            this.body = body;
            this.partial = partial;
        }

        private ObservedResponse(Response response) {
            this(response.version(), response.statusCode(), response::header, response.bodyBytes(), response.partialResponse());
        }

        private ObservedResponse(HttpClientResponse response) {
            this(response.version(), response.statusCode(), response::header, response.bodyBytes(), response.partialResponse());
        }

        public HttpVersion getVersion() {
            return this.version;
        }

        public int getStatus() {
            return this.status;
        }

        public Function<String, String> getHeader() {
            return this.header;
        }

        public byte[] getBody() {
            return this.body;
        }

        public HttpRangeBody getPartial() {
            return this.partial;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof ObservedResponse other
                && java.util.Objects.equals(this.version, other.version)
                && this.status == other.status
                && java.util.Objects.equals(this.header, other.header)
                && java.util.Objects.equals(this.body, other.body)
                && java.util.Objects.equals(this.partial, other.partial);
        }

        @Override
        public int hashCode() {
            int hash = java.util.Objects.hashCode(this.version);
            hash = 31 * hash + Integer.hashCode(this.status);
            hash = 31 * hash + java.util.Objects.hashCode(this.header);
            hash = 31 * hash + java.util.Objects.hashCode(this.body);
            hash = 31 * hash + java.util.Objects.hashCode(this.partial);
            return hash;
        }

        @Override
        public String toString() {
            return "ObservedResponse[version=" + this.version + ", status=" + this.status + ", header=" + this.header + ", body=" + this.body + ", partial=" + this.partial + "]";
        }
    }

    private static final class WireResponse {
        private final String path;
        private final String requestedRange;
        private final String contentType;
        private final List<String> ranges;
        private final String contentEncoding;
        private final byte[] body;

        private WireResponse(String path, String requestedRange, String contentType, List<String> ranges, String contentEncoding, byte[] body) {
            this.path = "/" + path;
            this.requestedRange = requestedRange;
            this.contentType = contentType;
            this.ranges = ranges;
            this.contentEncoding = contentEncoding;
            this.body = body;
        }

        public String getPath() {
            return this.path;
        }

        public String getRequestedRange() {
            return this.requestedRange;
        }

        public String getContentType() {
            return this.contentType;
        }

        public List<String> getRanges() {
            return this.ranges;
        }

        public String getContentEncoding() {
            return this.contentEncoding;
        }

        public byte[] getBody() {
            return this.body;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof WireResponse other
                && java.util.Objects.equals(this.path, other.path)
                && java.util.Objects.equals(this.requestedRange, other.requestedRange)
                && java.util.Objects.equals(this.contentType, other.contentType)
                && java.util.Objects.equals(this.ranges, other.ranges)
                && java.util.Objects.equals(this.contentEncoding, other.contentEncoding)
                && java.util.Objects.equals(this.body, other.body);
        }

        @Override
        public int hashCode() {
            int hash = java.util.Objects.hashCode(this.path);
            hash = 31 * hash + java.util.Objects.hashCode(this.requestedRange);
            hash = 31 * hash + java.util.Objects.hashCode(this.contentType);
            hash = 31 * hash + java.util.Objects.hashCode(this.ranges);
            hash = 31 * hash + java.util.Objects.hashCode(this.contentEncoding);
            hash = 31 * hash + java.util.Objects.hashCode(this.body);
            return hash;
        }

        @Override
        public String toString() {
            return "WireResponse[path=" + this.path + ", requestedRange=" + this.requestedRange + ", contentType=" + this.contentType + ", ranges=" + this.ranges + ", contentEncoding=" + this.contentEncoding + ", body=" + this.body + "]";
        }
    }

    private static final class Peer implements AutoCloseable {
        private final Server           server = new Server();
        private final ServerConnector  connector;
        private final boolean          secure;
        private final Queue<Throwable> errors = new ConcurrentLinkedQueue<>();

        private Peer(boolean h2, String transport, List<WireResponse> fixtures) throws Exception {
            this.secure = !StringUtils.equals("TCP", transport);
            HttpConfiguration configuration = new HttpConfiguration();
            HttpConnectionFactory http = new HttpConnectionFactory(configuration);
            if (this.secure) {
                SslContextFactory.Server ssl = new SslContextFactory.Server();
                ssl.setSslContext(serverTls);
                ssl.setIncludeProtocols(transport);
                ALPNServerConnectionFactory alpn = new ALPNServerConnectionFactory(h2 ? "h2" : "http/1.1");
                SslConnectionFactory tls = new SslConnectionFactory(ssl, alpn.getProtocol());
                this.connector = new ServerConnector(this.server, tls, alpn, h2 ? new HTTP2ServerConnectionFactory(configuration) : http);
            } else {
                this.connector = new ServerConnector(this.server, h2 ? new HTTP2CServerConnectionFactory(configuration) : http);
            }

            this.connector.setHost("127.0.0.1");
            this.connector.setPort(0);
            this.server.addConnector(this.connector);
            this.server.setHandler(new AbstractHandler() {
                @Override
                public void handle(String target, org.eclipse.jetty.server.Request base, HttpServletRequest request, HttpServletResponse response) throws IOException {
                    try {
                        assertEquals(h2 ? "HTTP/2.0" : "HTTP/1.1", request.getProtocol());
                        if (StringUtils.equals("/healthy", target)) {
                            response.setStatus(200);
                            response.setHeader("Accept-Ranges", "none");
                            response.setContentLength(7);
                            response.getOutputStream().write("healthy".getBytes(StandardCharsets.US_ASCII));
                            return;
                        }

                        if (StringUtils.equals(SELECTED_PATH, target)) {
                            sendSelectedRepresentation(request, response);
                            return;
                        }

                        WireResponse fixture = fixtures.stream().filter(item -> StringUtils.equals(target, item.path)).findFirst().orElseThrow();
                        assertEquals(fixture.requestedRange, request.getHeader("Range"));
                        response.setStatus(206);
                        response.setHeader("Content-Type", fixture.contentType);
                        if (fixture.contentEncoding != null) {
                            response.setHeader("Content-Encoding", fixture.contentEncoding);
                        }
                        for (String range : fixture.ranges) {
                            response.addHeader("Content-Range", range);
                        }
                        response.setContentLength(fixture.body.length);
                        response.getOutputStream().write(fixture.body);
                    } catch (Throwable e) {
                        errors.add(e);
                        throw e;
                    } finally {
                        base.setHandled(true);
                    }
                }
            });
            try {
                this.server.start();
            } catch (Throwable e) {
                this.server.stop();
                throw e;
            }
        }

        private static void sendSelectedRepresentation(HttpServletRequest request, HttpServletResponse response) throws IOException {
            response.setHeader("ETag", SELECTED_TAG);
            response.setHeader("Accept-Ranges", "bytes");
            response.setContentType("application/octet-stream");

            byte[] body = SELECTED;
            String range = request.getHeader("Range");
            if (range != null && StringUtils.equals(SELECTED_TAG, request.getHeader("If-Range"))) {
                response.setStatus(206);
                if (StringUtils.equals(SELECTED_MULTI, range)) {
                    response.setContentType(MIME_TYPE);
                    ByteArrayOutputStream envelope = new ByteArrayOutputStream();
                    writeSelectedPart(envelope, 7, 9);
                    writeSelectedPart(envelope, 0, 1);
                    envelope.writeBytes(ascii(CLOSE));
                    body = envelope.toByteArray();
                } else {
                    assertEquals(BYTE_REQUEST, range);
                    response.setHeader("Content-Range", "bytes 2-4/10");
                    body = Arrays.copyOfRange(SELECTED, 2, 5);
                }
            } else {
                response.setStatus(200);
            }

            response.setContentLength(body.length);
            response.getOutputStream().write(body);
        }

        private static void writeSelectedPart(ByteArrayOutputStream envelope, int first, int last) {
            envelope.writeBytes(ascii(OPEN + "Content-Type: application/octet-stream\r\nContent-Range: bytes " + first + "-" + last + "/" + SELECTED.length + "\r\n\r\n"));
            envelope.write(SELECTED, first, last - first + 1);
            envelope.writeBytes(ascii("\r\n"));
        }

        private String url(String path) {
            return (this.secure ? "https" : "http") + "://127.0.0.1:" + this.connector.getLocalPort() + path;
        }

        private Request request(WireResponse response) {
            return new Request.Builder().url(this.url(response.path)).header("Range", response.requestedRange).get().build();
        }

        @Override
        public void close() throws Exception {
            this.server.stop();
            assertTrue(this.errors.isEmpty(), this.errors.toString());
        }
    }
}
