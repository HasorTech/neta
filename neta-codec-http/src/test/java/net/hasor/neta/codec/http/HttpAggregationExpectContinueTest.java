/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class HttpAggregationExpectContinueTest extends HttpIncrementalAggregationTestSupport {
    @Test
    public void splitHeadersTriggerContinueBeforeBodyExactlyOnce() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta, false, 16)) {
                h.feed(h.start(), headers(HttpHeaderNames.EXPECT, "100-continue", HttpHeaderNames.CONTENT_LENGTH, "4"));
                assertTrue(h.pipe.channelOutbound().isEmpty());

                h.feed(new DefaultLastHttpHeaders());
                List<HttpObject> replies = receiveAndOutBound(h.pipe);
                assertEquals(1, replies.size());
                assertEquals(HttpStatus.CONTINUE, ((HttpResponse) replies.get(0)).status());

                free(replies);
                h.feed(new DefaultLastHttpContent(ascii("body")));

                assertInstanceOf(FullHttpRequest.class, h.dst.peekMessage());
                assertTrue(h.pipe.channelOutbound().isEmpty());
            }
        });
    }

    @Test
    public void oversizedSplitHeadersAreRejectedBeforeBodyAndNextRequestRecovers() throws Throwable {
        assertRejectedHead(HttpHeaderNames.CONTENT_LENGTH, "17", HttpStatus.REQUEST_ENTITY_TOO_LARGE);
    }

    @Test
    public void unsupportedSplitExpectationIsRejectedBeforeBody() throws Throwable {
        assertRejectedHead(HttpHeaderNames.EXPECT, "unsupported", HttpStatus.EXPECTATION_FAILED);
    }

    private void assertRejectedHead(String name, String value, HttpStatus status) throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta, false, 16)) {
                h.feed(h.start(), headers(name, value), new DefaultLastHttpHeaders());
                List<HttpObject> replies = receiveAndOutBound(h.pipe);
                assertEquals(1, replies.size());
                assertEquals(status, ((HttpResponse) replies.get(0)).status());

                free(replies);
                ByteBuf rejected = ascii("ignored");
                h.feed(new DefaultLastHttpContent(rejected));

                assertFalse(h.dst.hasMore());
                assertEquals(0, rejected.refCnt());

                h.feed(h.start(), new DefaultLastHttpHeaders(), new DefaultLastHttpContent(ByteBuf.EMPTY));
                assertEquals(1, h.dst.queueSize());
            }
        });
    }

    @Test
    public void oversizedTerminalBodyReleasesAllPartsAndRecovers() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta, false, 4)) {
                ByteBuf first = ascii("1234");
                ByteBuf last = ascii("5");

                h.feed(h.start(), new DefaultLastHttpHeaders(), new DefaultHttpContent(first));
                h.feed(new DefaultLastHttpContent(last));

                assertEquals(0, first.refCnt());
                assertEquals(0, last.refCnt());
                assertFalse(h.dst.hasMore());

                List<HttpObject> replies = receiveAndOutBound(h.pipe);
                assertEquals(HttpStatus.REQUEST_ENTITY_TOO_LARGE, ((HttpResponse) replies.get(0)).status());

                free(replies);
                h.feed(h.start(), new DefaultLastHttpHeaders(), new DefaultLastHttpContent(ByteBuf.EMPTY));
                assertInstanceOf(FullHttpRequest.class, h.dst.peekMessage());
            }
        });
    }

    @Test
    public void expectationChecksAllValuesAndKeepsClosePrecedence() throws Throwable {
        autoCloseNeta(neta -> {
            for (String first : new String[] { "", "100-CoNtInUe", "unsupported" }) {
                try (Harness h = new Harness(neta, false, 16)) {
                    DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                    headers.addHeader(HttpHeaderNames.EXPECT, first);
                    headers.addHeader(HttpHeaderNames.EXPECT, "unsupported");
                    headers.addHeader(HttpHeaderNames.CONNECTION, "keep-alive, CLOSE");
                    headers.addHeader(HttpHeaderNames.CONTENT_LENGTH, "4");

                    // 417 写完会自动关闭通道，等待实际关闭，避免再向已关闭的通道发起 flush。
                    var closed = new CountDownLatch(1);
                    h.pipe.channel().onClose(channel -> closed.countDown());
                    h.pipe.channel().receiveData(h.start(), headers);
                    assertTrue(closed.await(5, TimeUnit.SECONDS));
                    List<HttpObject> replies = receiveAndOutBound(h.pipe);
                    try {
                        assertEquals(1, replies.size());
                        assertEquals(HttpStatus.EXPECTATION_FAILED, ((HttpResponse) replies.get(0)).status());
                        assertEquals(HttpHeaderValues.CLOSE, ((HttpHeaders) replies.get(0)).getString(HttpHeaderNames.CONNECTION));
                    } finally {
                        free(replies);
                    }

                    assertTrue(h.context.getChannel().isClose());
                    assertTrue(h.pipe.channelInbound().isEmpty());
                }
            }
        });
    }

    @Test
    public void oversizedContinueRequestSendsOnly413() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta, false, 4)) {
                h.feed(h.start(), headers(HttpHeaderNames.EXPECT, "100-continue", HttpHeaderNames.CONTENT_LENGTH, "5"), new DefaultLastHttpHeaders());
                List<HttpObject> replies = receiveAndOutBound(h.pipe);
                try {
                    assertEquals(1, replies.size());
                    assertEquals(HttpStatus.REQUEST_ENTITY_TOO_LARGE, ((HttpResponse) replies.get(0)).status());
                } finally {
                    free(replies);
                }

                h.feed(new DefaultLastHttpContent(ascii("12345")));
                assertFalse(h.dst.hasMore());
            }
        });
    }
}
