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
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class HttpAggregationStreamIsolationTest extends HttpIncrementalAggregationTestSupport {
    @Test
    public void unfinishedMessageRejectsAnotherStartWithoutMergingIt() throws Throwable {
        for (boolean response : new boolean[] { false, true }) {
            for (long stream : new long[] { 0, 1, 3 }) {
                autoCloseNeta(neta -> {
                    try (Harness h = new Harness(neta, response, 4096)) {
                        ByteBuf body = ascii("first");
                        h.feed(h.start().streamId(stream == 0 ? 0 : 1), new DefaultLastHttpHeaders().streamId(stream == 0 ? 0 : 1), new DefaultHttpContent(body).streamId(stream == 0 ? 0 : 1));
                        HttpObject second = h.start().streamId(stream);
                        assertThrows(HttpProtocolStateException.class, () -> h.feed(second));
                        assertFalse(h.dst.hasMore());
                        assertEquals(0, body.refCnt());
                        assertSame(second, h.src.takeMessage());

                        second.release();
                        h.feed(h.start(), new DefaultLastHttpHeaders(), new DefaultLastHttpContent(ascii("next")));
                        assertEquals("next", utf8(((HttpContent) h.dst.peekMessage()).content()));
                    }
                });
            }
        }
    }

    @Test
    public void unfinishedMessageRejectsPartsAssignedToAnotherStream() throws Throwable {
        for (boolean response : new boolean[] { false, true }) {
            for (int kind = 0; kind < 4; kind++) {
                final int partKind = kind;
                autoCloseNeta(neta -> {
                    try (Harness h = new Harness(neta, response, 4096)) {
                        ByteBuf body = ascii("first");
                        h.feed(h.start().streamId(1), new DefaultLastHttpHeaders().streamId(1), new DefaultHttpContent(body).streamId(1));
                        HttpObject foreign;
                        if (partKind == 0) {
                            foreign = new DefaultHttpHeaders().addHeader("X-Foreign", "value");
                        } else if (partKind == 1) {
                            foreign = new DefaultHttpContent(ascii("foreign"));
                        } else if (partKind == 2) {
                            foreign = new DefaultLastHttpContent(ascii("foreign"));
                        } else {
                            foreign = new DefaultTrailerHttpHeaders().addHeader("X-Trailer", "value");
                        }
                        foreign.streamId(3);

                        assertThrows(HttpProtocolStateException.class, () -> h.feed(foreign));
                        assertFalse(h.dst.hasMore());
                        assertEquals(0, body.refCnt());
                        assertSame(foreign, h.src.takeMessage());

                        foreign.release();
                    }
                });
            }
        }
    }

    @Test
    public void discardingMessageRejectsATerminalFromAnotherStream() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta, false, 1)) {
                DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                headers.addHeader(HttpHeaderNames.CONTENT_LENGTH, "2");
                headers.streamId(1);
                h.feed(h.start().streamId(1), headers);
                List<HttpObject> rejected = receiveAndOutBound(h.pipe);
                try {
                    assertEquals(1, rejected.size());
                    assertEquals(413, ((HttpResponse) rejected.get(0)).status().code());
                } finally {
                    free(rejected);
                }

                HttpObject foreign = new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(3);
                assertThrows(HttpProtocolStateException.class, () -> h.feed(foreign));
                assertSame(foreign, h.src.takeMessage());

                foreign.release();
                assertFalse(h.dst.hasMore());
            }
        });
    }

    @Test
    public void unassignedPartsInheritTheCurrentMessageStream() throws Throwable {
        for (boolean response : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                try (Harness h = new Harness(neta, response, 4096)) {
                    h.feed(h.start().streamId(1), new DefaultLastHttpHeaders(), new DefaultLastHttpContent(ascii("body")));
                    assertEquals(1, h.dst.peekMessage().streamId());
                    assertEquals("body", utf8(((HttpContent) h.dst.peekMessage()).content()));
                }
            });
        }
    }
}
