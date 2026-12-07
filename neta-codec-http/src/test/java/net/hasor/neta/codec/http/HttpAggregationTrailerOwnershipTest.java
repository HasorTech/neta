/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoStatus;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class HttpAggregationTrailerOwnershipTest extends HttpIncrementalAggregationTestSupport {
    @Test
    public void finalizationKeepsTrailingFieldsSeparateFromInitialHeaders() throws Throwable {
        for (boolean response : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                try (Harness h = new Harness(neta, response, 4096)) {
                    DefaultTrailerHttpHeaders trailer = new DefaultTrailerHttpHeaders();
                    trailer.addHeader("X-Trail", "kept");
                    h.feed(h.start(), new DefaultLastHttpHeaders(), new DefaultHttpContent(ascii("body")), trailer, new DefaultLastHttpContent(ByteBuf.EMPTY));
                    HttpHeaders result = (HttpHeaders) h.dst.peekMessage();
                    assertEquals("4", result.getString(HttpHeaderNames.CONTENT_LENGTH));
                    assertNull(result.getString(HttpHeaderNames.TRANSFER_ENCODING));
                    assertNull(result.getString("X-Trail"));
                    TrailerHttpHeaders actual = response ? ((FullHttpResponse) result).trailingHeaders() : ((FullHttpRequest) result).trailingHeaders();
                    assertSame(trailer, actual);
                    assertEquals("kept", actual.getString("X-Trail"));
                }
            });
        }
    }

    @Test
    public void forbiddenTrailingFramingFieldsReleasePendingBody() throws Throwable {
        for (boolean response : new boolean[] { false, true }) {
            for (String name : new String[] { HttpHeaderNames.CONTENT_LENGTH, HttpHeaderNames.TRANSFER_ENCODING }) {
                autoCloseNeta(neta -> {
                    try (Harness h = new Harness(neta, response, 4096)) {
                        ByteBuf body = ascii("body");
                        h.feed(h.start(), new DefaultLastHttpHeaders(), new DefaultHttpContent(body));
                        CountingTrailers trailer = new CountingTrailers();
                        trailer.addHeader(name, "999");

                        assertThrows(HttpProtocolException.class, () -> h.feed(trailer));
                        assertEquals(1, trailer.releases);
                        assertEquals(0, body.refCnt());
                        assertFalse(h.dst.hasMore());
                    }
                });
            }
        }
    }

    @Test
    public void contentAfterTrailersReleasesBothBodyAndTrailerState() throws Throwable {
        for (boolean response : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                try (Harness h = new Harness(neta, response, 4096)) {
                    ByteBuf body = ascii("body");
                    ByteBuf extra = ascii("late");
                    CountingTrailers trailer = new CountingTrailers();
                    trailer.addHeader("X-Trail", "value");
                    h.feed(h.start(), new DefaultLastHttpHeaders(), new DefaultHttpContent(body), trailer);

                    assertThrows(HttpProtocolStateException.class, () -> h.feed(new DefaultLastHttpContent(extra)));
                    assertEquals(0, body.refCnt());
                    assertEquals(0, extra.refCnt());
                    assertEquals(1, trailer.releases);
                    assertFalse(h.dst.hasMore());
                }
            });
        }
    }

    @Test
    public void closeReleasesTrailersWhileTerminalOutputIsBlocked() throws Throwable {
        for (boolean response : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                ByteBuf body = ascii("body");
                CountingTrailers trailer = new CountingTrailers();
                trailer.addHeader("X-Trail", "value");
                try (Harness h = new Harness(neta, response, 4096)) {
                    assertTrue(h.dst.offerMessage(h.start()));
                    assertEquals(ProtoStatus.Next, h.feed(h.start(), new DefaultLastHttpHeaders(), new DefaultHttpContent(body), trailer, new DefaultLastHttpContent(ByteBuf.EMPTY)));
                    assertEquals(1, body.refCnt());
                    assertEquals(0, trailer.releases);
                }

                assertEquals(0, body.refCnt());
                assertEquals(1, trailer.releases);
            });
        }
    }

    @Test
    public void fullMessageOwnsAndReleasesAllTrailerBlocksAfterTransfer() throws Throwable {
        for (boolean response : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                try (Harness h = new Harness(neta, response, 4096)) {
                    ByteBuf body = ascii("body");
                    CountingTrailers first = new CountingTrailers();
                    CountingTrailers second = new CountingTrailers();
                    first.addHeader("X-Trail", "first");
                    second.addHeader("X-Trail", "second");
                    h.feed(h.start(), new DefaultLastHttpHeaders(), new DefaultHttpContent(body), first, second, new DefaultLastHttpContent(ByteBuf.EMPTY));

                    assertEquals(0, first.releases);
                    assertEquals(1, second.releases);

                    HttpObject full = h.dst.takeMessage();
                    try {
                        TrailerHttpHeaders actual = response ? ((FullHttpResponse) full).trailingHeaders() : ((FullHttpRequest) full).trailingHeaders();
                        assertSame(first, actual);
                        assertEquals(List.of("first", "second"), actual.getValues("X-Trail"));
                        assertNull(((HttpHeaders) full).getString("X-Trail"));
                    } finally {
                        full.release();
                    }

                    assertEquals(1, first.releases);
                    assertEquals(1, second.releases);
                    assertEquals(0, body.refCnt());
                }
            });
        }
    }

    private static class CountingTrailers extends DefaultTrailerHttpHeaders {
        private int releases;

        @Override
        public void release() {
            this.releases++;
            super.release();
        }
    }
}
