/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import java.util.List;
import java.util.Set;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoStatus;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class HttpAggregationHeaderFinalizationTest extends HttpIncrementalAggregationTestSupport {
    @Test
    public void failedHeaderMergeReleasesCurrentAndPreviouslyOwnedParts() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta, false, 4096)) {
                CountingHeaders first = new CountingHeaders();
                CountingHeaders broken = new CountingHeaders() {
                    @Override
                    public int headerSize() {
                        throw new IllegalStateException("header access failed");
                    }
                };
                ByteBuf body = ascii("partial");

                h.feed(h.start(), first, new DefaultHttpContent(body));
                try {
                    h.feed(broken);
                    fail("expected failed header access");
                } catch (IllegalStateException expected) {
                    assertEquals("header access failed", expected.getMessage());
                }

                assertEquals(1, first.releases);
                assertEquals(1, broken.releases);
                assertEquals(0, body.refCnt());
            }
        });
    }

    @Test
    public void emptyBadHeaderBlockPreservesFailureMetadata() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta, false, 4096)) {
                HttpHeaders bad = new DefaultLastHttpHeaders().markBad("invalid header");
                h.feed(h.start(), headers("X-First", "one"), bad, new DefaultLastHttpContent(ByteBuf.EMPTY));

                assertTrue(h.dst.peekMessage().isBad());
                assertEquals("invalid header", h.dst.peekMessage().badReason());
            }
        });
    }

    @Test
    public void finalLengthPreservesEquivalentTextAndNormalizesInvalidValues() throws Throwable {
        for (boolean response : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                try (Harness h = new Harness(neta, response, 4096)) {
                    for (String value : new String[] { null, "4", "004", "+004", " 4 ", "2", "-1", "invalid", "9223372036854775808" }) {
                        DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                        if (value != null) {
                            headers.addHeader(HttpHeaderNames.CONTENT_LENGTH, value);
                        }
                        h.feed(h.start(), headers, new DefaultLastHttpContent(ascii("body")));
                        HttpObject full = h.dst.takeMessage();
                        try {
                            String expected = StringUtils.equals("4", value) || StringUtils.equals("004", value) || StringUtils.equals(" 4 ", value) ? value : "4";
                            assertEquals(expected, ((HttpHeaders) full).getString(HttpHeaderNames.CONTENT_LENGTH));
                            assertEquals(4, ((HttpContent) full).content().readableBytes());
                        } finally {
                            full.release();
                        }
                    }
                }
            });
        }
    }

    @Test
    public void finalizationKeepsAllPrecedingTransferCodingsInFieldOrder() throws Throwable {
        for (boolean response : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                try (Harness h = new Harness(neta, response, 4096)) {
                    for (boolean encodingFirst : new boolean[] { false, true }) {
                        for (boolean separateFields : new boolean[] { false, true }) {
                            DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                            if (!encodingFirst) {
                                headers.addHeader("X-Between", "kept");
                            }
                            headers.addHeader("tRaNsFeR-EnCoDiNg", separateFields ? "custom, gzip" : "custom, gzip, ChUnKeD");
                            if (encodingFirst) {
                                headers.addHeader("X-Between", "kept");
                            }
                            if (separateFields) {
                                headers.addHeader(HttpHeaderNames.TRANSFER_ENCODING, "chunked");
                            }
                            h.feed(h.start(), headers, new DefaultLastHttpContent(ascii("body")));
                            HttpObject full = h.dst.takeMessage();
                            try {
                                HttpHeaders result = (HttpHeaders) full;
                                assertEquals(List.of(), result.getValues(HttpHeaderNames.CONTENT_LENGTH));
                                assertEquals(List.of("custom, gzip"), result.getValues(HttpHeaderNames.TRANSFER_ENCODING));
                                assertEquals("kept", result.getString("X-Between"));
                            } finally {
                                full.release();
                            }
                        }
                    }
                }
            });
        }
    }

    @Test
    public void finalizationSeesHeaderReplacementByHeadersClosedHook() throws Throwable {
        for (boolean response : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                try (Harness h = new Harness(neta, response, 4096)) {
                    h.afterHeadersClosed = headers -> {
                        headers.setHeader(HttpHeaderNames.CONTENT_LENGTH, "999");
                        headers.setHeader("X-Hook", "changed");
                    };
                    h.feed(h.start(), headers(HttpHeaderNames.CONTENT_LENGTH, "4"), new DefaultLastHttpHeaders(), new DefaultLastHttpContent(ascii("body")));
                    HttpHeaders result = (HttpHeaders) h.dst.peekMessage();
                    assertEquals("4", result.getString(HttpHeaderNames.CONTENT_LENGTH));
                    assertEquals("changed", result.getString("X-Hook"));
                }
            });
        }
    }

    @Test
    public void finalizationSeesMutableHeaderValuesChangedByHook() throws Throwable {
        for (boolean response : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                try (Harness h = new Harness(neta, response, 4096)) {
                    StringBuilder length = new StringBuilder("4");
                    DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                    headers.addHeader(HttpHeaderNames.CONTENT_LENGTH, length);
                    h.afterHeadersClosed = ignored -> length.replace(0, length.length(), "999");
                    h.feed(h.start(), headers, new DefaultLastHttpContent(ascii("body")));
                    HttpHeaders result = (HttpHeaders) h.dst.peekMessage();
                    assertEquals("4", result.getString(HttpHeaderNames.CONTENT_LENGTH));
                    assertFalse(result.containsHeader(HttpHeaderNames.TRANSFER_ENCODING));

                    h.dst.takeMessage().release();

                    StringBuilder encoding = new StringBuilder("gzip");
                    headers = new DefaultLastHttpHeaders();
                    headers.addHeader(HttpHeaderNames.TRANSFER_ENCODING, encoding);
                    h.afterHeadersClosed = ignored -> encoding.append(", chunked");
                    h.feed(h.start(), headers, new DefaultLastHttpContent(ascii("opaque")));
                    result = (HttpHeaders) h.dst.peekMessage();

                    assertNull(result.getString(HttpHeaderNames.CONTENT_LENGTH));
                    assertEquals("gzip", result.getString(HttpHeaderNames.TRANSFER_ENCODING));
                }
            });
        }
    }

    @Test
    public void finalizationWithoutTerminalHeadersStillNormalizesLength() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta, false, 4096)) {
                h.feed(h.start(), headers("X-Only", "value"), new DefaultLastHttpContent(ascii("body")));
                assertEquals("4", ((HttpHeaders) h.dst.peekMessage()).getString(HttpHeaderNames.CONTENT_LENGTH));
            }
        });
    }

    @Test
    public void resumedFinalizationReadsHookRetainedHeadersAgain() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta, false, 4096)) {
                HttpHeaders[] retained = new HttpHeaders[1];
                h.afterHeadersClosed = headers -> retained[0] = headers;
                HttpObject occupied = h.start();
                assertTrue(h.dst.offerMessage(occupied));

                h.feed(h.start(), headers(HttpHeaderNames.CONTENT_LENGTH, "4"), new DefaultLastHttpHeaders(), new DefaultLastHttpContent(ascii("body")));
                retained[0].setHeader(HttpHeaderNames.CONTENT_LENGTH, "999");
                h.dst.takeMessage().release();

                assertEquals(ProtoStatus.Next, h.run());
                assertEquals("4", ((HttpHeaders) h.dst.peekMessage()).getString(HttpHeaderNames.CONTENT_LENGTH));
            }
        });
    }

    @Test
    public void rawEncodingEntryRemainsReadableAndReleasesItsSource() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta, false, 4096)) {
                ByteBuf source = ascii("Transfer-Encoding:gzip");
                DefaultHttpHeaderEntry entry = DefaultHttpHeaderEntry.materializeDecodedEntry(source, 0, 17, 18, 4, null, null);
                DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                headers.addHeaderEntry(entry);
                h.feed(h.start(), headers, new DefaultLastHttpContent(ByteBuf.EMPTY));

                assertEquals("Transfer-Encoding", entry.getName());
                assertEquals("gzip", ((HttpHeaders) h.dst.peekMessage()).getString(HttpHeaderNames.TRANSFER_ENCODING));

                h.dst.takeMessage().release();
                assertTrue(source.isFree());
            }
        });
    }

    @Test
    public void headerHookFailureReleasesOwnedPartsAndResetsState() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta, false, 4096)) {
                CountingHeaders headers = new CountingHeaders();
                h.afterHeadersClosed = ignored -> {
                    throw new IllegalStateException("hook failed");
                };
                try {
                    h.feed(h.start(), headers, new DefaultLastHttpHeaders());
                    fail("expected hook failure");
                } catch (IllegalStateException expected) {
                    assertEquals("hook failed", expected.getMessage());
                    assertEquals(1, headers.releases);
                }

                h.afterHeadersClosed = ignored -> {
                };
                h.feed(h.start(), new DefaultLastHttpHeaders(), new DefaultLastHttpContent(ByteBuf.EMPTY));
                assertInstanceOf(FullHttpRequest.class, h.dst.peekMessage());
            }
        });
    }

    @Test
    public void requestFinalizationUsesCustomHeaderStorage() throws Throwable {
        assertCustomHeaderStorage(false);
    }

    @Test
    public void responseFinalizationUsesCustomHeaderStorage() throws Throwable {
        assertCustomHeaderStorage(true);
    }

    private void assertCustomHeaderStorage(boolean response) throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta, response, 4096)) {
                for (String encoding : new String[] { null, "gzip", "chunked" }) {
                    ForwardingHeaders headers = new ForwardingHeaders();
                    if (encoding == null) {
                        headers.addHeader(HttpHeaderNames.CONTENT_LENGTH, "004");
                    } else {
                        headers.addHeader(HttpHeaderNames.TRANSFER_ENCODING, encoding);
                    }
                    h.feed(h.start(), headers, new DefaultLastHttpContent(ascii("body")));
                    HttpObject full = h.dst.takeMessage();
                    try {
                        HttpHeaders result = (HttpHeaders) full;
                        assertEquals(encoding == null ? "004" : StringUtils.equals("chunked", encoding) ? "4" : null, result.getString(HttpHeaderNames.CONTENT_LENGTH));
                        assertEquals(StringUtils.equals("gzip", encoding) ? "gzip" : null, result.getString(HttpHeaderNames.TRANSFER_ENCODING));
                        assertEquals(4, ((HttpContent) full).content().readableBytes());
                    } finally {
                        full.release();
                    }

                    assertEquals(0, headers.headerSize());
                }
            }
        });
    }

    private static class ForwardingHeaders extends DefaultLastHttpHeaders {
        private final DefaultHttpHeaders delegate = new DefaultHttpHeaders();

        @Override
        public DefaultHttpHeaders addHeader(String name, String value) {
            this.delegate.addHeader(name, value);
            return this;
        }

        @Override
        public DefaultHttpHeaders setHeader(String name, String value) {
            this.delegate.setHeader(name, value);
            return this;
        }

        @Override
        public DefaultHttpHeaders removeHeader(String name) {
            this.delegate.removeHeader(name);
            return this;
        }

        @Override
        public DefaultHttpHeaders clearHeader() {
            this.delegate.clearHeader();
            return this;
        }

        @Override
        public DefaultHttpHeaders appendHeaders(HttpHeaders headers) {
            this.delegate.appendHeaders(headers);
            return this;
        }

        @Override
        public String getString(String name) {
            return this.delegate.getString(name);
        }

        @Override
        public long getLong(String name, long fallback) {
            return this.delegate.getLong(name, fallback);
        }

        @Override
        public int getInt(String name, int fallback) {
            return this.delegate.getInt(name, fallback);
        }

        @Override
        public List<String> getValues(String name) {
            return this.delegate.getValues(name);
        }

        @Override
        public Set<String> headerNames() {
            return this.delegate.headerNames();
        }

        @Override
        public boolean containsHeader(String name) {
            return this.delegate.containsHeader(name);
        }

        @Override
        public int headerSize() {
            return this.delegate.headerSize();
        }

        @Override
        public void release() {
            this.delegate.release();
            super.release();
        }
    }
}
