/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoStatus;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class HttpAggregationBodyOwnershipTest extends HttpIncrementalAggregationTestSupport {
    @Test
    public void requestConsumesPartsBeforeEndWithoutPublishing() throws Throwable {
        assertIncrementalOwnership(false);
    }

    @Test
    public void responseConsumesPartsBeforeEndWithoutPublishing() throws Throwable {
        assertIncrementalOwnership(true);
    }

    private void assertIncrementalOwnership(boolean response) throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta, response, 4096)) {
                CountingHeaders first = new CountingHeaders();
                first.addHeader("X-First", "one");
                CountingHeaders second = new CountingHeaders();
                second.addHeader("X-Second", "two");
                ByteBuf body = ascii("body");
                CountingContent part = new CountingContent(body);
                h.feed(h.start(), first, second, new DefaultLastHttpHeaders(), part);

                assertFalse(h.dst.hasMore());
                assertFalse(h.src.hasMore());
                assertTrue(h.src.queueNames().isEmpty());
                assertEquals(0, first.releases);
                assertEquals(1, second.releases);
                assertEquals(1, part.releases);
                assertNull(part.content());
                assertEquals(1, body.refCnt());

                h.feed(new DefaultLastHttpContent(ByteBuf.EMPTY));
                HttpObject full = h.dst.takeMessage();
                try {
                    assertSame(body, ((HttpContent) full).content());
                    assertEquals("one", ((HttpHeaders) full).getString("X-First"));
                    assertEquals("two", ((HttpHeaders) full).getString("X-Second"));
                    assertEquals("4", ((HttpHeaders) full).getString(HttpHeaderNames.CONTENT_LENGTH));
                } finally {
                    full.release();
                }

                assertEquals(1, first.releases);
                assertEquals(0, body.refCnt());
            }
        });
    }

    @Test
    public void requestWaitsForOutputSlotWithoutLosingTerminalPart() throws Throwable {
        assertBackpressure(false);
    }

    @Test
    public void responseWaitsForOutputSlotWithoutLosingTerminalPart() throws Throwable {
        assertBackpressure(true);
    }

    private void assertBackpressure(boolean response) throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta, response, 4096)) {
                HttpObject occupied = h.start();
                assertTrue(h.dst.offerMessage(occupied));
                ByteBuf body = ascii("last");
                DefaultLastHttpContent last = new DefaultLastHttpContent(body);
                assertEquals(ProtoStatus.Next, h.feed(h.start(), new DefaultLastHttpHeaders(), last));
                assertSame(last, h.src.peekMessage());
                assertSame(occupied, h.dst.takeMessage());

                occupied.release();

                assertEquals(ProtoStatus.Next, h.run());
                assertFalse(h.src.hasMore());
                assertEquals(1, h.dst.queueSize());

                HttpObject full = h.dst.takeMessage();
                assertSame(body, ((HttpContent) full).content());

                full.release();
                assertEquals(0, body.refCnt());
                h.run();
                assertFalse(h.dst.hasMore());
            }
        });
    }

    @Test
    public void closeReleasesPartiallyAggregatedRequestAndResponse() throws Throwable {
        for (boolean response : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                ByteBuf body = ascii("unfinished");
                CountingHeaders headers = new CountingHeaders();

                try (Harness h = new Harness(neta, response, 4096)) {
                    h.feed(h.start(), headers, new DefaultHttpContent(body));
                    assertEquals(1, body.refCnt());
                }

                assertEquals(0, body.refCnt());
                assertEquals(1, headers.releases);
            });
        }
    }

    @Test
    public void transparentEventReleasesPartialStateAndResumes() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta, false, 4096)) {
                ByteBuf body = ascii("unfinished");
                h.feed(h.start(), new DefaultLastHttpHeaders(), new DefaultHttpContent(body));
                h.pipe.channel().fireEvent(HttpThroughEvent.class, new HttpThroughEvent(true));
                assertEquals(0, body.refCnt());

                DefaultHttpByteBuf raw = new DefaultHttpByteBuf(ascii("raw"));
                h.feed(raw);
                assertSame(raw, h.dst.takeMessage());

                raw.release();
                h.pipe.channel().fireEvent(HttpThroughEvent.class, new HttpThroughEvent(false));
                h.feed(h.start(), new DefaultLastHttpHeaders(), new DefaultLastHttpContent(ByteBuf.EMPTY));
                assertInstanceOf(FullHttpRequest.class, h.dst.peekMessage());
            }
        });
    }

    @Test
    public void responseLimitFailureReleasesPartialState() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta, true, 4)) {
                ByteBuf first = ascii("1234");
                ByteBuf last = ascii("5");

                h.feed(h.start(), new DefaultLastHttpHeaders(), new DefaultHttpContent(first));
                try {
                    h.feed(new DefaultLastHttpContent(last));
                    fail("expected size limit failure");
                } catch (HttpContentTooLargeException expected) {
                    assertEquals(0, first.refCnt());
                    assertEquals(0, last.refCnt());
                }

                h.feed(h.start(), new DefaultLastHttpHeaders(), new DefaultLastHttpContent(ByteBuf.EMPTY));
                assertInstanceOf(FullHttpResponse.class, h.dst.peekMessage());
            }
        });
    }

    @Test
    public void largeSingleBodyRetainsOriginalBufferForBothRoles() throws Throwable {
        for (boolean response : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                try (Harness h = new Harness(neta, response, 4096)) {
                    ByteBuf body = ByteBuf.wrap(new byte[2048]);
                    DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                    headers.addHeader(HttpHeaderNames.CONTENT_LENGTH, "2048");
                    h.feed(h.start(), headers, new DefaultLastHttpContent(body));
                    assertSame(body, ((HttpContent) h.dst.peekMessage()).content());

                    h.dst.takeMessage().release();
                    assertEquals(0, body.refCnt());
                }
            });
        }
    }

    @Test
    public void upstreamErrorReleasesPartialMessageWithoutClearingException() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta, false, 4096)) {
                ByteBuf body = ascii("partial");
                h.feed(h.start(), new DefaultLastHttpHeaders(), new DefaultHttpContent(body));
                h.aggregator.onError(h.context, new IllegalStateException("upstream failed"), () -> fail("must propagate error"));
                assertEquals(0, body.refCnt());

                h.feed(h.start(), new DefaultLastHttpHeaders(), new DefaultLastHttpContent(ByteBuf.EMPTY));
                assertInstanceOf(FullHttpRequest.class, h.dst.peekMessage());
            }
        });
    }

    @Test
    public void customRequestLineTransfersOwnershipToFullMessage() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta, false, 4096)) {
                CustomRequest request = new CustomRequest();
                request.streamId(42).markBad("custom metadata");
                h.feed(request, new DefaultLastHttpHeaders(), new DefaultLastHttpContent(ByteBuf.EMPTY));
                assertEquals(0, request.releases);

                FullHttpRequest full = (FullHttpRequest) h.dst.takeMessage();
                try {
                    assertEquals("/custom", full.uri());
                    assertEquals(42, full.streamId());
                    assertEquals("custom metadata", full.badReason());
                } finally {
                    full.release();
                }

                assertEquals(1, request.releases);
            }
        });
    }

    @Test
    public void emptyPartsBeforeAndAfterFirstBodyKeepOriginalBuffer() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta, false, 4096)) {
                ByteBuf firstEmpty = ByteBuf.wrap(new byte[0]);
                ByteBuf lastEmpty = ByteBuf.wrap(new byte[0]);
                ByteBuf body = ascii("body");

                h.feed(h.start(), new DefaultLastHttpHeaders(), new DefaultHttpContent(firstEmpty), new DefaultHttpByteBuf(body), new DefaultLastHttpContent(lastEmpty));

                assertTrue(firstEmpty.isFree());
                assertTrue(lastEmpty.isFree());
                assertSame(body, ((HttpContent) h.dst.peekMessage()).content());

                h.dst.takeMessage().release();
                assertTrue(body.isFree());
            }
        });
    }

    private static class CustomRequest extends AbstractHttpObject<HttpRequest> implements HttpRequest {
        private final DefaultHttpRequest delegate = new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/custom");
        private       int                releases;

        @Override
        protected HttpRequest self() {
            return this;
        }

        @Override
        public HttpVersion protocolVersion() {
            return this.delegate.protocolVersion();
        }

        @Override
        public HttpRequest protocolVersion(HttpVersion version) {
            this.delegate.protocolVersion(version);
            return this;
        }

        @Override
        public HttpMethod method() {
            return this.delegate.method();
        }

        @Override
        public HttpRequest method(HttpMethod method) {
            this.delegate.method(method);
            return this;
        }

        @Override
        public boolean isMethodSensitive() {
            return this.delegate.isMethodSensitive();
        }

        @Override
        public HttpRequest method(HttpMethod method, boolean sensitive) {
            this.delegate.method(method, sensitive);
            return this;
        }

        @Override
        public String uri() {
            return this.delegate.uri();
        }

        @Override
        public HttpRequest uri(String uri) {
            this.delegate.uri(uri);
            return this;
        }

        @Override
        public boolean isUriSensitive() {
            return this.delegate.isUriSensitive();
        }

        @Override
        public String scheme() {
            return this.delegate.scheme();
        }

        @Override
        public HttpRequest scheme(String scheme) {
            this.delegate.scheme(scheme);
            return this;
        }

        @Override
        public boolean isSchemeSensitive() {
            return this.delegate.isSchemeSensitive();
        }

        @Override
        public HttpRequest scheme(String scheme, boolean sensitive) {
            this.delegate.scheme(scheme, sensitive);
            return this;
        }

        @Override
        public HttpRequest uri(String uri, boolean sensitive) {
            this.delegate.uri(uri, sensitive);
            return this;
        }

        @Override
        public void release() {
            this.releases++;
            this.delegate.release();
            this.resetHttpObjectState();
        }
    }

    private static class CountingContent extends DefaultHttpContent {
        private int releases;

        private CountingContent(ByteBuf content) {
            super(content);
        }

        @Override
        public void release() {
            this.releases++;
            super.release();
        }
    }
}
