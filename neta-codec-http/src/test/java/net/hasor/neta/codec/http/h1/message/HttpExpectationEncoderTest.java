/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.message;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "oneSlot={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class HttpExpectationEncoderTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { false }, new Object[] { true });
    }

    private final boolean oneSlot;

    public HttpExpectationEncoderTest(boolean oneSlot) {
        this.oneSlot = oneSlot;
    }

    @Test
    public void emptyFullRequestsCannotAdvertiseContinue() throws Throwable {
        for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1 }) {
            for (String framing : version == HttpVersion.HTTP_1_0 ? new String[] { "none", "fixed" } : new String[] { "none", "fixed", "chunked", "trailers" }) {
                autoCloseNeta(neta -> {
                    VirtualPipe pipe = open(neta);
                    FullHttpRequest request = request(version, "");
                    request.setHeader(HttpHeaderNames.EXPECT, "extension=\"one,100-continue,two\", 100-Continue");
                    if (StringUtils.equals(framing, "fixed")) {
                        request.setHeader(HttpHeaderNames.CONTENT_LENGTH, "0");
                    } else if (StringUtils.equals(framing, "chunked")) {
                        request.setHeader(HttpHeaderNames.TRANSFER_ENCODING, "chunked");
                    } else if (StringUtils.equals(framing, "trailers")) {
                        request.trailingHeaders().setHeader("X-End", "done");
                    }
                    reject(pipe, request);
                });
            }
        }
    }

    @Test
    public void stagedEmptyFramingRejectsTheFinalHeaderBlock() throws Throwable {
        for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1 }) {
            for (boolean length : new boolean[] { false, true }) {
                autoCloseNeta(neta -> {
                    VirtualPipe pipe = open(neta);
                    free(sendAndOutBound(pipe, new DefaultHttpRequest(version, HttpMethod.POST, "/"), new DefaultHttpHeaders().addHeader(HttpHeaderNames.EXPECT, ", 100-continue ,")));
                    DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                    headers.setHeader(HttpHeaderNames.HOST, "example.test");
                    if (length) {
                        headers.setHeader(HttpHeaderNames.CONTENT_LENGTH, "0");
                    }
                    reject(pipe, headers);
                });
            }
        }
    }

    @Test
    public void unknownLengthCannotFinishWithoutAnyExpectedContent() throws Throwable {
        for (boolean trailers : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta);
                free(sendAndOutBound(pipe, new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/"), headers(true), new DefaultHttpContent(ByteBuf.EMPTY)));
                reject(pipe, trailers ? new DefaultTrailerHttpHeaders().addHeader("X-End", "done") : new DefaultLastHttpContent(ByteBuf.EMPTY));
            });
        }
    }

    @Test
    public void realUploadsAndFollowingEmptyRequestsKeepIndependentCounters() throws Throwable {
        for (boolean chunked : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta);
                String head = text(sendAndOutBound(pipe, new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/"), headers(chunked)));
                assertTrue(head.contains("expect: 100-Continue"), head);
                assertEquals("", text(sendAndOutBound(pipe, new DefaultHttpContent(ByteBuf.EMPTY))));

                String body = text(sendAndOutBound(pipe, new DefaultHttpContent(ascii("abc")), new DefaultLastHttpContent(ByteBuf.EMPTY)));
                assertEquals(chunked ? "3\r\nabc\r\n0\r\n\r\n" : "abc", body);

                FullHttpRequest next = request(HttpVersion.HTTP_1_1, "");
                assertTrue(text(sendAndOutBound(pipe, next)).endsWith("\r\n\r\n"));
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
                assertFalse(pipe.channel().isClose());
            });
        }
    }

    @Test
    public void completeUploadsRemainLegalInBothHttp1Versions() throws Throwable {
        for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1 }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta);
                FullHttpRequest request = request(version, "abc");
                request.setHeader(HttpHeaderNames.EXPECT, "100-continue");
                request.setHeader(HttpHeaderNames.CONTENT_LENGTH, "3");

                assertTrue(text(sendAndOutBound(pipe, request)).endsWith("\r\n\r\nabc"));
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
            });
        }
    }

    @Test
    public void quotedAndParameterizedExtensionsAreNotBareContinue() throws Throwable {
        for (String expectation : new String[] { "extension=\"one,100-continue,two\"", "extension=\"one\\\",100-continue,two\"", "100-continue=value" }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta);
                FullHttpRequest request = request(HttpVersion.HTTP_1_1, "");
                request.setHeader(HttpHeaderNames.EXPECT, expectation);
                request.setHeader(HttpHeaderNames.CONTENT_LENGTH, "0");

                assertTrue(text(sendAndOutBound(pipe, request)).endsWith("\r\n\r\n"));
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
            });
        }
    }

    private FullHttpRequest request(HttpVersion version, String content) {
        FullHttpRequest request = new DefaultFullHttpRequest(version, HttpMethod.POST, "/", ascii(content));
        request.setHeader(HttpHeaderNames.HOST, "example.test");
        request.setHeader(HttpHeaderNames.CONNECTION, "keep-alive");
        return request;
    }

    private LastHttpHeaders headers(boolean chunked) {
        DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
        headers.setHeader(HttpHeaderNames.HOST, "example.test");
        headers.addHeader(HttpHeaderNames.EXPECT, "extension=\"one,100-continue,two\"");
        headers.addHeader(HttpHeaderNames.EXPECT, "100-Continue");
        headers.setHeader(chunked ? HttpHeaderNames.TRANSFER_ENCODING : HttpHeaderNames.CONTENT_LENGTH, chunked ? "chunked" : "3");
        return headers;
    }

    private VirtualPipe open(NetManager manager) throws Throwable {
        return openVirtualPipe(manager, ctx -> {
            if (this.oneSlot) {
                ProtoConfig capacity = new ProtoConfig();
                capacity.setSndSlotSize(1);
                ctx.addLastEncoder("bounded", capacity, (context, src, dst) -> {
                    while (src.hasMore() && dst.hasSlot()) {
                        dst.offerMessage(src.takeMessage());
                    }
                    return ProtoStatus.Next;
                });
            }
            ctx.addLastEncoder("http", new HttpRequestEncoder());
        }, VrtSoConfig.asClient());
    }

    private void reject(VirtualPipe pipe, HttpObject message) throws Throwable {
        ByteBuf body = message instanceof HttpContent ? ((HttpContent) message).content() : null;
        Throwable failure = null;

        try {
            pipe.channel().sendData(message).get(3, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            failure = e.getCause();
        }

        List<ByteBuf> output = drainQueue(pipe.channelOutbound());
        try {
            assertTrue(output.isEmpty(), "invalid expectation reached the wire");
            assertTrue(failure instanceof HttpProtocolException || pipe.channelOutboundErrors().stream().anyMatch(HttpProtocolException.class::isInstance), "missing protocol rejection: " + failure + " / " + pipe.channelOutboundErrors());
            assertTrue(pipe.channel().isClose());
        } finally {
            free(output);
            pipe.channel().closeNow();
        }
        if (body != null && body != ByteBuf.EMPTY) {
            assertEquals(0, body.refCnt());
        }
    }
}
