/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.message;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.codec.http.HttpMethod;
import org.eclipse.jetty.http.*;
import org.eclipse.jetty.http2.HTTP2Session;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "transport={0},oneSlot={1},nested={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2ResponseFieldRulesInteropTest extends Http2ResponseRejectionInteropTestSupport {
    public Http2ResponseFieldRulesInteropTest(String transport, boolean oneSlot, boolean nested) {
        super(transport, oneSlot, nested);
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void malformedResponseFieldsPreserveSiblingAndCompressionState() throws Exception {
        String[][] invalid = { { "connection", "close" }, { "keep-alive", "timeout=1" }, { "proxy-connection", "close" }, { "upgrade", "h2c" }, { "transfer-encoding", "chunked" }, { "X-invalid", "value" }, { "", "value" }, { "x:invalid", "value" }, { "x-invalid", "a\u0000b" }, { "x-invalid", "a\r\nb" }, { "x-invalid", " leading" }, { "x-invalid", "trailing\t" }, { ":method", "GET" }, { ":status", "200" }, { ":unknown", "value" }, { "te", "trailers" }, { "te", "gzip" }, { "content-length", "1" }, { "content-length", "-1" }, { "content-length", "1, 2" } };
        this.rejectFields(invalid, false);
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void malformedResponseTrailersPreserveSiblingAndCompressionState() throws Exception {
        String[][] invalid = { { ":status", "200" }, { ":method", "GET" }, { "content-length", "4" }, { "connection", "close" }, { "transfer-encoding", "chunked" }, { "te", "trailers" }, { "X-invalid", "value" }, { "", "value" }, { "x-invalid", "a\r\nb" } };
        this.rejectFields(invalid, true);
    }

    private void rejectFields(String[][] invalid, boolean trailers) throws Exception {
        try (Peer peer = new Peer()) {
            for (int index = 0; index < invalid.length; index++) {
                int bad = peer.open(false, true);
                int sibling = peer.open(false, true);
                peer.response(sibling, 4, false);
                peer.data(sibling, "bo", false);
                if (trailers) {
                    peer.response(bad, 4, false);
                    peer.data(bad, "body", false);
                }
                HttpField marker = new HttpField("x-after-fault-" + index, "retained");
                HttpFields fields = new HttpFields();
                fields.add(new InvalidField(invalid[index][0], invalid[index][1]));
                fields.add(marker);
                peer.localResets.add((long) bad);
                MetaData metadata = trailers ? new MetaData(org.eclipse.jetty.http.HttpVersion.HTTP_2, fields) : new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, fields);
                peer.headers(bad, metadata, true);
                peer.awaitLocalReset(bad);

                assertNull(peer.received.get(bad));
                peer.assertPartitionClosed(bad);
                assertTrue(peer.partitions.contains(PartitionKey.newKey(sibling)));
                assertEquals(0, peer.closed.get(sibling).get());
                assertNotNull(((HTTP2Session) peer.session).getGenerator().getHpackEncoder().getHpackContext().get(marker), "Jetty must index the valid field after the fault");

                peer.data(sibling, "dy", false);
                HttpFields ending = new HttpFields();
                ending.add(marker);
                peer.headers(sibling, new MetaData(org.eclipse.jetty.http.HttpVersion.HTTP_2, ending), true);
                ResponseData response = peer.awaitResponse(sibling, "body");
                assertEquals("retained", response.trailers.get(marker.getName()));
                peer.assertPartitionClosed(sibling);
                peer.control(marker);
                peer.healthy();
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void noContentResponseTrailersPreserveSiblingAndCompressionState() throws Exception {
        this.rejectResponseTrailers(204);
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void notModifiedResponseTrailersPreserveSiblingAndCompressionState() throws Exception {
        this.rejectResponseTrailers(304);
    }

    private void rejectResponseTrailers(int status) throws Exception {
        for (int fragment : new int[] { 0, 3 }) {
            try (Peer peer = new Peer(fragment)) {
                for (HttpMethod method : new HttpMethod[] { HttpMethod.GET, HttpMethod.HEAD }) {
                    for (boolean empty : new boolean[] { false, true }) {
                        int bad = peer.open(false, true, method);
                        int sibling = peer.open(false, true);
                        peer.response(sibling, 4, false);
                        peer.data(sibling, "bo", false);
                        HttpField marker = new HttpField("x-status-trailer-" + bad, "retained");
                        HttpFields initial = new HttpFields();
                        if (empty) {
                            initial.add(marker);
                        }
                        peer.expectedStatuses.put(bad, status);
                        peer.headers(bad, new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, status, initial), false);
                        HttpFields trailing = new HttpFields();
                        if (!empty) {
                            trailing.add(marker);
                        }
                        peer.localResets.add((long) bad);
                        peer.headers(bad, new MetaData(org.eclipse.jetty.http.HttpVersion.HTTP_2, trailing), true);

                        assertTrue(waitUntil(() -> peer.received.containsKey(bad) || peer.netaResets.containsKey((long) bad) || !peer.errors.isEmpty(), 5000), peer.errors.toString());
                        assertTrue(peer.errors.isEmpty(), peer.errors.toString());
                        assertNull(peer.received.get(bad), "invalid status trailers reached the application");
                        peer.awaitLocalReset(bad);

                        peer.assertPartitionClosed(bad);
                        assertTrue(peer.partitions.contains(PartitionKey.newKey(sibling)));
                        assertEquals(0, peer.closed.get(sibling).get());
                        assertNotNull(((HTTP2Session) peer.session).getGenerator().getHpackEncoder().getHpackContext().get(marker), "Jetty must retain the indexed field");
                        peer.data(sibling, "dy", false);
                        HttpFields ending = new HttpFields();
                        ending.add(marker);
                        peer.headers(sibling, new MetaData(org.eclipse.jetty.http.HttpVersion.HTTP_2, ending), true);

                        assertEquals("retained", peer.awaitResponse(sibling, "body").trailers.get(marker.getName()));
                        peer.assertPartitionClosed(sibling);
                        peer.control(marker);
                        peer.healthy();
                    }
                }
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nonemptyResetContentResetsOnlyItsStream() throws Exception {
        for (int fragment : new int[] { 0, 3 }) {
            try (Peer peer = new Peer(fragment)) {
                for (boolean withLength : new boolean[] { false, true }) {
                    int bad = peer.open(false, true);
                    int sibling = peer.open(false, true);
                    peer.response(sibling, 4, false);
                    peer.data(sibling, "bo", false);

                    HttpField marker = new HttpField("x-reset-content-" + bad, "retained");
                    HttpFields initial = new HttpFields();
                    if (withLength) {
                        initial.put("content-length", "1");
                    }
                    initial.add(marker);
                    peer.expectedStatuses.put(bad, 205);
                    peer.localResets.add((long) bad);
                    peer.headers(bad, new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 205, initial), false);
                    if (!withLength) {
                        peer.data(bad, "x", true);
                    }
                    peer.awaitLocalReset(bad);
                    assertNull(peer.received.get(bad), "invalid 205 reached the application");
                    peer.assertPartitionClosed(bad);

                    assertTrue(peer.partitions.contains(PartitionKey.newKey(sibling)));
                    peer.data(sibling, "dy", true);
                    peer.awaitResponse(sibling, "body");
                    peer.assertPartitionClosed(sibling);
                    peer.control(marker);
                }
                peer.healthy();
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void emptyResponseTrailersRemainValidForHeadAndResetContent() throws Exception {
        for (int fragment : new int[] { 0, 3 }) {
            try (Peer peer = new Peer(fragment)) {
                for (HttpMethod method : new HttpMethod[] { HttpMethod.GET, HttpMethod.HEAD }) {
                    for (int status : new int[] { 200, 205 }) {
                        for (boolean empty : new boolean[] { false, true }) {
                            int stream = peer.open(false, true, method);
                            HttpFields initial = new HttpFields();
                            String length = method == HttpMethod.HEAD ? "123" : "0";
                            initial.put("content-length", length);
                            peer.expectedStatuses.put(stream, status);
                            peer.headers(stream, new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, status, initial), false);
                            HttpFields trailers = new HttpFields();
                            if (!empty) {
                                trailers.put("x-end", "done");
                            }
                            peer.headers(stream, new MetaData(org.eclipse.jetty.http.HttpVersion.HTTP_2, trailers), true);
                            ResponseData response = peer.awaitResponse(stream, "");
                            assertEquals(length, response.headers.get("content-length"));
                            assertEquals(empty ? null : "done", response.trailers.get("x-end"));
                            peer.assertPartitionClosed(stream);
                        }
                    }
                }
                peer.healthy();
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void largeFragmentedResponsesAndTrailersKeepFieldsAndCompressionState() throws Exception {
        for (boolean trailers : new boolean[] { false, true }) {
            try (Peer peer = new Peer(16)) {
                int stream = peer.open(false, true);
                if (trailers) {
                    peer.response(stream, 4, false);
                    peer.data(stream, "body", false);
                }
                String value = "abcdefghijklmnopqrstuvwxyz".repeat(64);
                HttpFields fields = new HttpFields();
                fields.add("x-probe", value);
                HttpField marker = new HttpField("x-tail", "retained-tail");
                fields.add(marker);
                MetaData metadata = trailers ? new MetaData(org.eclipse.jetty.http.HttpVersion.HTTP_2, fields) : new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, fields);
                peer.headers(stream, metadata, true);
                ResponseData response = peer.awaitResponse(stream, trailers ? "body" : "");
                Map<String, String> decoded = trailers ? response.trailers : response.headers;
                assertEquals(value, decoded.get("x-probe"));
                assertEquals(marker.getValue(), decoded.get(marker.getName()));
                assertTrue(peer.headerFragments.get((long) stream).get() > 10, "native Jetty must fragment the large block");
                peer.assertPartitionClosed(stream);
                peer.control(marker);
                peer.healthy();
            }
        }
    }

    /** Jetty owns compression and framing; only this literal field is deliberately malformed. */
    private static final class InvalidField extends PreEncodedHttpField {
        private final byte[] name;
        private final byte[] value;

        private InvalidField(String name, String value) {
            super(HttpHeader.CONTENT_TYPE, "application/octet-stream");
            this.name = name.getBytes(StandardCharsets.US_ASCII);
            this.value = value.getBytes(StandardCharsets.US_ASCII);
            assertTrue(this.name.length < 127 && this.value.length < 127);
        }

        @Override
        public void putTo(ByteBuffer buffer, org.eclipse.jetty.http.HttpVersion version) {
            assertEquals(org.eclipse.jetty.http.HttpVersion.HTTP_2, version);
            buffer.put((byte) 0).put((byte) this.name.length).put(this.name).put((byte) this.value.length).put(this.value);
        }
    }
}
