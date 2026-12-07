/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.pipeline;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "{0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("versions")
public class Http1InputClosedTest extends AbstractHttpTest {
    public static Collection<Object[]> versions() {
        return Arrays.asList(new Object[] { HttpVersion.HTTP_1_0 }, new Object[] { HttpVersion.HTTP_1_1 });
    }

    private final HttpVersion version;

    public Http1InputClosedTest(HttpVersion version) {
        this.version = version;
    }

    @Test
    public void closeDelimitedResponseFinishesAcrossEverySplitWithOneSlotOutput() throws Throwable {
        String wire = this.version.text() + " 200 OK\r\nX-Test: final\r\n\r\nbody-data";
        autoCloseNeta(neta -> {
            for (int split = 0; split <= wire.length(); split++) {
                VirtualPipe pipe = client(neta, true);
                try {
                    sendRequest(pipe);
                    pipe.channel().receiveData(ascii(wire.substring(0, split)));
                    pipe.channel().receiveData(ascii(wire.substring(split)));
                    assertTrue(pipe.channelInbound().isEmpty());
                    pipe.channel().notifyInputClosed();
                    List<HttpObject> output = drainQueue(pipe.channelInbound());
                    try {
                        assertEquals(1, output.size(), "split=" + split);
                        FullHttpResponse response = (FullHttpResponse) output.get(0);
                        assertFalse(response.isBad());
                        assertEquals("body-data", response.content().getString(0, 9, StandardCharsets.US_ASCII));
                        assertEquals("final", response.getString("X-Test"));
                        assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                    } finally {
                        free(output);
                    }
                } finally {
                    pipe.channel().close().get(5, TimeUnit.SECONDS);
                }
            }
        });
    }

    @Test
    public void everyRecognizedTruncatedFixedLengthPrefixIsAnError() throws Throwable {
        String wire = this.version.text() + " 200 OK\r\nContent-Length: 4\r\n\r\ndata";
        autoCloseNeta(neta -> {
            // Before the status prefix is complete, RFC 1945 treats HTTP/1.0 input as Simple-Response.
            int first = this.version == HttpVersion.HTTP_1_0 ? "HTTP/1.0 200 ".length() : 0;
            for (int end = first; end < wire.length(); end++) {
                VirtualPipe pipe = client(neta, true);
                try {
                    sendRequest(pipe);
                    pipe.channel().receiveData(ascii(wire.substring(0, end)));
                    pipe.channel().notifyInputClosed();

                    assertTrue(pipe.channelInbound().isEmpty(), "end=" + end);
                    assertFalse(pipe.channelInboundErrors().isEmpty(), "end=" + end);
                    assertInstanceOf(HttpProtocolException.class, pipe.channelInboundErrors().peek());
                } finally {
                    free(drainQueue(pipe.channelInbound()));
                    pipe.channel().close().get(5, TimeUnit.SECONDS);
                }
            }
        });
    }

    @Test
    public void lastCloseDelimitedResponseSurvivesAnotherUnansweredRequest() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = client(neta, false);
            try {
                sendRequest(pipe);
                sendRequest(pipe);
                pipe.channel().receiveData(ascii(this.version.text() + " 200 OK\r\n\r\nfirst"));
                pipe.channel().notifyInputClosed();
                List<HttpObject> output = drainQueue(pipe.channelInbound());
                try {
                    assertEquals(1, output.size());
                    assertEquals("first", ((HttpContent) output.get(0)).content().getString(0, 5, StandardCharsets.US_ASCII));
                    assertFalse(pipe.channelInboundErrors().isEmpty());
                } finally {
                    free(output);
                }
            } finally {
                pipe.channel().close().get(5, TimeUnit.SECONDS);
            }
        });
    }

    @Test
    public void localAbortCannotCompleteACloseDelimitedResponse() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = client(neta, true);
            sendRequest(pipe);
            ByteBuf input = ascii(this.version.text() + " 200 OK\r\n\r\nunfinished");
            pipe.channel().receiveData(input);
            pipe.channel().closeNow();
            pipe.channel().close().get(5, TimeUnit.SECONDS);

            assertTrue(pipe.channelInbound().isEmpty());
            assertTrue(input.isFree());
        });
    }

    @Test
    public void requestHalfCloseKeepsStagedResponseWritableUntilItsLastContent() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("http", new HttpServerDuplex());
                ctx.addLastDecoder("aggregate", new HttpRequestAggregator());
            }, VrtSoConfig.asServer());
            try {
                List<HttpObject> requests = receiveAndIntBound(pipe, ascii("GET / HTTP/1.1\r\nHost: localhost\r\n\r\n"));
                assertEquals(1, requests.size());

                free(requests);
                pipe.channel().notifyInputClosed();
                assertFalse(pipe.channel().isClose());

                DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                headers.addHeader(HttpHeaderNames.CONTENT_LENGTH, "4");
                free(sendAndOutBound(pipe, new DefaultHttpResponse(this.version, HttpStatus.OK), headers));
                assertFalse(pipe.channel().isClose());

                List<ByteBuf> body = sendAndOutBound(pipe, new DefaultLastHttpContent(ascii("data")));
                assertEquals("data", text(body));
                assertTrue(pipe.channelInboundErrors().isEmpty());
                if (this.version == HttpVersion.HTTP_1_1) {
                    assertTrue(pipe.channel().isHalfClosed());
                } else {
                    assertTrue(pipe.channel().isClose());
                }
            } finally {
                pipe.channel().close().get(5, TimeUnit.SECONDS);
            }
        });
    }

    @Test
    public void incompleteRequestsAtEofReceive400WithoutReachingApplication() throws Throwable {
        for (String suffix : new String[] { "Content-Length: 10\r\n\r\nabc", "X-Unfinished: value\r\n" }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                    ctx.addLast("http", new HttpServerDuplex());
                    ProtoConfig bounded = new ProtoConfig();
                    bounded.setRcvSlotSize(1);
                    ctx.addLastDecoder("aggregate", bounded, new HttpRequestAggregator());
                }, VrtSoConfig.asServer());
                try {
                    pipe.channel().receiveData(ascii("POST / " + this.version.text() + "\r\nHost: localhost\r\n" + suffix));
                    pipe.channel().notifyInputClosed();

                    assertTrue(pipe.channelInbound().isEmpty());
                    assertTrue(pipe.channel().isClose());

                    pipe.channel().close().get(5, TimeUnit.SECONDS);
                    String response = text(receiveAndOutBound(pipe));
                    assertTrue(response.startsWith("HTTP/1.1 400"), response);
                } finally {
                    pipe.channel().close().get(5, TimeUnit.SECONDS);
                }
            });
        }
    }

    private VirtualPipe client(NetManager neta, boolean bounded) throws Throwable {
        return openVirtualPipe(neta, ctx -> {
            ctx.addLast("http", new HttpClientDuplex());
            ProtoConfig config = new ProtoConfig();
            config.setRcvSlotSize(bounded ? 1 : -1);
            ctx.addLast("aggregate", config, new HttpClientDuplexAggregator());
        }, VrtSoConfig.asClient());
    }

    private void sendRequest(VirtualPipe pipe) throws Throwable {
        DefaultFullHttpRequest request = new DefaultFullHttpRequest(this.version, HttpMethod.GET, "/", ByteBuf.EMPTY);
        request.addHeader(HttpHeaderNames.HOST, "localhost");
        if (this.version == HttpVersion.HTTP_1_0) {
            request.addHeader(HttpHeaderNames.CONNECTION, "keep-alive");
        }
        free(sendAndOutBound(pipe, request));
    }
}
