/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "first={0}, oneSlot={1}, coalesced={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class HttpPipelinedExpectationTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1 }) {
            for (boolean oneSlot : new boolean[] { false, true }) {
                for (boolean coalesced : new boolean[] { false, true }) {
                    result.add(new Object[] { version, oneSlot, coalesced });
                }
            }
        }

        return result;
    }

    private final HttpVersion firstVersion;
    private final boolean     oneSlot;
    private final boolean     coalesced;

    public HttpPipelinedExpectationTest(HttpVersion firstVersion, boolean oneSlot, boolean coalesced) {
        this.firstVersion = firstVersion;
        this.oneSlot = oneSlot;
        this.coalesced = coalesced;
    }

    @Test
    public void continueWaitsForTheEarlierFinalResponse() throws Throwable {
        verify(100, false);
    }

    @Test
    public void tooLargeWaitsForTheEarlierFinalResponse() throws Throwable {
        verify(413, false);
    }

    @Test
    public void unsupportedExpectationWaitsForTheEarlierFinalResponse() throws Throwable {
        verify(417, false);
    }

    @Test
    public void continueResumesAlreadyQueuedContent() throws Throwable {
        verify(100, true);
    }

    @Test
    public void tooLargeResumesAlreadyQueuedContent() throws Throwable {
        verify(413, true);
    }

    @Test
    public void unsupportedExpectationResumesAlreadyQueuedContent() throws Throwable {
        verify(417, true);
    }

    @Test
    public void modeResetCannotDropAWaitingContinue() throws Throwable {
        verify(100, false, true);
        verify(100, true, true);
    }

    @Test
    public void modeResetCannotDropAWaitingTooLargeResponse() throws Throwable {
        verify(413, false, true);
        verify(413, true, true);
    }

    @Test
    public void modeResetCannotDropAWaitingExpectationFailure() throws Throwable {
        verify(417, false, true);
        verify(417, true, true);
    }

    @Test
    public void publicRejectedModeEventsPreserveWaitingContinue() throws Throwable {
        verify(100, false, true, true);
        verify(100, true, true, true);
    }

    @Test
    public void publicRejectedModeEventsPreserveWaitingTooLargeResponse() throws Throwable {
        verify(413, false, true, true);
        verify(413, true, true, true);
    }

    @Test
    public void publicRejectedModeEventsPreserveWaitingExpectationFailure() throws Throwable {
        verify(417, false, true, true);
        verify(417, true, true, true);
    }

    @Test
    public void closeWhileWaitingReleasesBufferedInput() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ProtoConfig limits = new ProtoConfig();
                if (this.oneSlot) {
                    limits.setRcvSlotSize(1);
                    limits.setSndSlotSize(1);
                }
                ctx.addLast("http", limits, new HttpServerDuplex());
                ctx.addLastDecoder("aggregate", limits, new HttpRequestAggregator(16));
            }, VrtSoConfig.asServer());

            ByteBuf input = ascii("GET /first " + this.firstVersion + "\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n" + "POST /second HTTP/1.1\r\nHost: localhost\r\nExpect: 100-continue\r\nContent-Length: 3\r\n\r\nabc");

            try {
                free(receiveAndIntBound(pipe, input));
                assertEquals("", text(drainQueue(pipe.channelOutbound())));

                pipe.channel().closeNow();

                assertEquals(0, input.refCnt());
                assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
            } finally {
                pipe.channel().closeNow();
                free(drainQueue(pipe.channelInbound()));
                free(drainQueue(pipe.channelOutbound()));
            }
        });
    }

    @Test
    public void stagedFirstResponseMustFinishBeforeContinue() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ProtoConfig limits = new ProtoConfig();
                if (this.oneSlot) {
                    limits.setRcvSlotSize(1);
                    limits.setSndSlotSize(1);
                }
                ctx.addLast("http", limits, new HttpServerDuplex());
                ctx.addLastDecoder("aggregate", limits, new HttpRequestAggregator(16));
            }, VrtSoConfig.asServer());
            try {
                free(receiveAndIntBound(pipe, ascii("GET /first " + this.firstVersion + "\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n" + "POST /second HTTP/1.1\r\nHost: localhost\r\nExpect: 100-continue\r\nContent-Length: 3\r\n\r\n")));
                assertEquals("", text(drainQueue(pipe.channelOutbound())));

                DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                headers.setHeader(HttpHeaderNames.CONTENT_LENGTH, "5");
                String head = text(sendAndOutBound(pipe, new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK), headers, new DefaultHttpContent(ascii("fir"))));
                assertEquals("HTTP/1.1 200 OK\r\ncontent-length: 5\r\n\r\nfir", head);

                String tail = text(sendAndOutBound(pipe, new DefaultLastHttpContent(ascii("st"))));
                assertEquals("stHTTP/1.1 100 Continue\r\n\r\n", tail);

                free(receiveAndIntBound(pipe, ascii("abc")));

                assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
            } finally {
                pipe.channel().closeNow();
                free(drainQueue(pipe.channelInbound()));
                free(drainQueue(pipe.channelOutbound()));
            }
        });
    }

    private void verify(int status, boolean optimistic) throws Throwable {
        verify(status, optimistic, false);
    }

    private void verify(int status, boolean optimistic, boolean modeReset) throws Throwable {
        this.verify(status, optimistic, modeReset, false);
    }

    private void verify(int status, boolean optimistic, boolean modeReset, boolean publicReset) throws Throwable {
        autoCloseNeta(neta -> {
            ProtoContext[] aggregateContext = new ProtoContext[1];
            int[] publishedModeChecks = { 0 };
            HttpRequestAggregator aggregator = new HttpRequestAggregator(16) {
                @Override
                public void onInit(String name, int poolSize, ProtoContext context) {
                    super.onInit(name, poolSize, context);
                    aggregateContext[0] = context;
                }
            };
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ProtoConfig limits = new ProtoConfig();
                if (this.oneSlot) {
                    limits.setRcvSlotSize(1);
                    limits.setSndSlotSize(1);
                }
                ctx.addLast("http", limits, new HttpServerDuplex() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, boolean receive, ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<HttpObject> rcvDown, ProtoRcvQueue<HttpObject> sndUp, ProtoSndQueue<ByteBuf> sndDown) throws Throwable {
                        HttpContextImpl state = context.context(HttpContextImpl.class);
                        long before = state.publishedResponses();
                        ProtoStatus result = super.onMessage(context, receive, rcvUp, rcvDown, sndUp, sndDown);

                        // The first final response has reached the send queue. The resumed reader has not run yet.
                        if (modeReset && !receive && before == 0 && state.publishedResponses() == 1) {
                            assertWaitingModeRejected(aggregator, aggregateContext[0]);
                            publishedModeChecks[0]++;
                        }
                        return result;
                    }
                });
                ctx.addLastDecoder("aggregate", limits, aggregator);
            }, VrtSoConfig.asServer());

            List<HttpObject> published = new ArrayList<>();

            try {
                String first = "GET /first " + this.firstVersion + "\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n";
                String body = status == 413 ? "0123456789abcdefg" : "abc";
                String second = "POST /second HTTP/1.1\r\nHost: localhost\r\nContent-Length: " + body.length() + "\r\nExpect: " + (status == 417 ? "unsupported" : "100-continue") + "\r\n\r\n";
                if (optimistic) {
                    second += body;
                }
                if (this.coalesced) {
                    published.addAll(receiveAndIntBound(pipe, ascii(first + second)));
                } else {
                    published.addAll(receiveAndIntBound(pipe, ascii(first)));
                    published.addAll(receiveAndIntBound(pipe, ascii(second)));
                }

                assertEquals("", text(drainQueue(pipe.channelOutbound())), "automatic response overtook the first request");
                assertFalse(pipe.channel().isClose(), "automatic response closed the connection before the earlier final");
                assertEquals(1, published.size());
                assertEquals("/first", ((HttpRequest) published.get(0)).uri());

                free(published);
                published.clear();

                if (modeReset) {
                    if (publicReset) {
                        assertWaitingPublicModeRejected(aggregateContext[0], pipe);
                    } else {
                        assertWaitingModeRejected(aggregator, aggregateContext[0]);
                    }
                }

                String wire = text(sendAndOutBound(pipe, response("first")));
                String firstWire = "HTTP/1.1 200 OK\r\ncontent-length: 5\r\n\r\nfirst";
                assertTrue(wire.startsWith(firstWire), wire);
                // The queued response must survive every rejected mode change and follow the first final response.
                String automatic = wire.substring(firstWire.length());
                if (status == 100) {
                    assertEquals("HTTP/1.1 100 Continue\r\n\r\n", automatic);
                } else {
                    assertTrue(automatic.startsWith("HTTP/1.1 " + status + " "), automatic);
                    assertFalse(automatic.contains("100 Continue"), automatic);
                }

                published.addAll(optimistic ? drainQueue(pipe.channelInbound()) : receiveAndIntBound(pipe, ascii(body)));
                assertEquals(status == 100 ? 1 : 0, published.size());
                if (status == 100) {
                    FullHttpRequest request = (FullHttpRequest) published.get(0);
                    assertEquals("/second", request.uri());
                    assertEquals(body, utf8(request.content()));
                    assertTrue(text(sendAndOutBound(pipe, response("second"))).endsWith("\r\n\r\nsecond"));
                }
                free(published);
                published.clear();

                published.addAll(receiveAndIntBound(pipe, ascii("GET /third HTTP/1.1\r\nHost: localhost\r\n\r\n")));

                assertEquals(1, published.size());
                assertEquals("/third", ((HttpRequest) published.get(0)).uri());
                assertTrue(text(sendAndOutBound(pipe, response("third"))).endsWith("\r\n\r\nthird"));
                assertFalse(pipe.channel().isClose());
                assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
                if (modeReset) {
                    assertEquals(1, publishedModeChecks[0], "pending response was not tested between publication and consumption");

                    free(published);
                    published.clear();
                    pipe.channel().fireEvent(HttpThroughEvent.class, new HttpThroughEvent(true, 7));
                    published.addAll(receiveAndIntBound(pipe, ascii("raw")));

                    assertEquals(1, published.size());
                    assertInstanceOf(HttpByteBuf.class, published.get(0));
                    assertEquals(7, published.get(0).streamId());
                    assertEquals("raw", utf8(((HttpByteBuf) published.get(0)).content()));
                }
            } finally {
                free(published);
                pipe.channel().closeNow();
                free(drainQueue(pipe.channelInbound()));
                free(drainQueue(pipe.channelOutbound()));
            }
        });
    }

    private FullHttpResponse response(String body) {
        FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, ascii(body));
        response.setHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(body.length()));
        return response;
    }

    private void assertWaitingModeRejected(HttpRequestAggregator aggregator, ProtoContext context) {
        HttpContextImpl state = context.context(HttpContextImpl.class);
        for (boolean enabled : new boolean[] { false, true }) {
            assertThrows(HttpProtocolStateException.class, () -> state.switchTransparentMode(enabled, 7));

            SoEvent event = SoEventObject.of(context.getChannel(), HttpThroughEvent.class, new HttpThroughEvent(enabled, 7));
            assertThrows(HttpProtocolStateException.class, () -> aggregator.onEvent(context, event));
            assertFalse(state.isTransparentMode());
            assertEquals(0, state.transparentStreamId());
        }
    }

    private void assertWaitingPublicModeRejected(ProtoContext context, VirtualPipe pipe) throws Throwable {
        HttpContextImpl state = context.context(HttpContextImpl.class);
        for (boolean outbound : new boolean[] { true, false }) {
            for (boolean enabled : new boolean[] { false, true }) {
                HttpThroughEvent event = new HttpThroughEvent(enabled, 7);
                if (outbound) {
                    context.fireEventSnd(HttpThroughEvent.class, event);
                } else {
                    pipe.channel().fireEvent(HttpThroughEvent.class, event);
                }
                List<Throwable> errors = drainQueue(outbound ? pipe.channelOutboundErrors() : pipe.channelInboundErrors());
                assertEquals(1, errors.size(), errors.toString());
                Throwable reason = errors.get(0);
                while (reason.getCause() != null)
                    reason = reason.getCause();

                assertInstanceOf(HttpProtocolStateException.class, reason, reason.toString());
                assertFalse(state.isTransparentMode());
                assertEquals(0, state.transparentStreamId());
                assertFalse(pipe.channel().isClose());
            }
        }
    }
}
