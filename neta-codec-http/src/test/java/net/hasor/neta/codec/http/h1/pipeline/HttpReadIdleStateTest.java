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
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "server={0}, version={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class HttpReadIdleStateTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { false, HttpVersion.HTTP_1_0 }, new Object[] { true, HttpVersion.HTTP_1_0 }, new Object[] { false, HttpVersion.HTTP_1_1 }, new Object[] { true, HttpVersion.HTTP_1_1 });
    }

    private final boolean     server;
    private final HttpVersion version;

    public HttpReadIdleStateTest(boolean server, HttpVersion version) {
        this.server = server;
        this.version = version;
    }

    @Test
    public void timeoutAtEveryWireSplitPreservesDecodeAndAggregationState() throws Throwable {
        String initial = this.server ? "POST /idle " + this.version.text() : this.version.text() + " 200 OK";
        for (boolean chunked : this.version == HttpVersion.HTTP_1_1 ? new boolean[] { false, true } : new boolean[] { false }) {
            String wire = initial + "\r\nHost: localhost\r\nX-Test: untouched\r\nConnection: keep-alive\r\n" + (chunked ? "Transfer-Encoding: chunked\r\n\r\n2\r\nda\r\n2\r\nta\r\n0\r\nX-End: done\r\n\r\n" : "Content-Length: 4\r\n\r\ndata");
            autoCloseNeta(neta -> {
                for (int split = 0; split <= wire.length(); split++) {
                    AtomicInteger notifications = new AtomicInteger();
                    VirtualPipe pipe = open(neta, notifications, true);

                    try {
                        if (!this.server) {
                            FullHttpRequest request = new DefaultFullHttpRequest(this.version, HttpMethod.GET, "/idle", null);
                            request.addHeader(HttpHeaderNames.HOST, "localhost");
                            request.addHeader(HttpHeaderNames.CONNECTION, "keep-alive");
                            free(sendAndOutBound(pipe, request));
                        }
                        pipe.channel().receiveData(ascii(wire.substring(0, split)));
                        notifyIdle(pipe);

                        assertEquals(1, notifications.get());
                        assertFalse(pipe.channel().isClose());

                        pipe.channel().receiveData(ascii(wire.substring(split)));
                        List<HttpObject> messages = drainQueue(pipe.channelInbound());
                        try {
                            assertEquals(1, messages.size(), "split=" + split + " chunked=" + chunked);
                            HttpObject message = messages.get(0);
                            ByteBuf body = ((HttpContent) message).content();
                            assertEquals("data", body.getString(0, body.readableBytes(), StandardCharsets.US_ASCII));
                            assertEquals("untouched", ((HttpHeaders) message).getString("X-Test"));
                            if (chunked) {
                                HttpHeaders trailers = this.server ? ((FullHttpRequest) message).trailingHeaders() : ((FullHttpResponse) message).trailingHeaders();
                                assertEquals("done", trailers.getString("X-End"));
                            }
                            assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                        } finally {
                            free(messages);
                        }
                    } finally {
                        pipe.channel().close().get(5, TimeUnit.SECONDS);
                    }
                }
            });
        }
    }

    @Test
    public void timeoutDoesNotDiscardAlreadyAggregatedBodyObjects() throws Throwable {
        autoCloseNeta(neta -> {
            AtomicInteger notifications = new AtomicInteger();
            VirtualPipe pipe = open(neta, notifications, false);

            try {
                HttpObject initial = this.server ? new DefaultHttpRequest(this.version, HttpMethod.POST, "/idle") : new DefaultHttpResponse(this.version, HttpStatus.OK);
                DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                headers.addHeader(HttpHeaderNames.CONTENT_LENGTH, "4");
                pipe.channel().receiveData(initial);
                pipe.channel().receiveData(headers);
                pipe.channel().receiveData(new DefaultHttpContent(ascii("da")));
                notifyIdle(pipe);
                pipe.channel().receiveData(new DefaultLastHttpContent(ascii("ta")));
                List<HttpObject> messages = drainQueue(pipe.channelInbound());
                try {
                    assertEquals(1, notifications.get());
                    assertEquals(1, messages.size());
                    ByteBuf body = ((HttpContent) messages.get(0)).content();
                    assertEquals("data", body.getString(0, body.readableBytes(), StandardCharsets.US_ASCII));
                    assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                } finally {
                    free(messages);
                }
            } finally {
                pipe.channel().close().get(5, TimeUnit.SECONDS);
            }
        });
    }

    private VirtualPipe open(NetManager neta, AtomicInteger notifications, boolean decode) throws Throwable {
        return openVirtualPipe(neta, ctx -> {
            if (decode) {
                if (this.server) {
                    ctx.addLast("http", new HttpServerDuplex());
                } else {
                    ctx.addLast("http", new HttpClientDuplex());
                }
            }
            ProtoConfig bounded = new ProtoConfig();
            bounded.setRcvSlotSize(1);
            if (this.server) {
                ctx.addLastDecoder("aggregate", bounded, new HttpRequestAggregator());
            } else {
                ctx.addLastDecoder("aggregate", bounded, new HttpResponseAggregator());
            }
            ctx.addLastDecoder("application", new ProtoHandler<HttpObject, HttpObject>() {
                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) {
                    while (src.hasMore() && dst.hasSlot()) {
                        dst.offerMessage(src.takeMessage());
                    }
                    return ProtoStatus.Next;
                }

                @Override
                public ProtoStatus onError(ProtoContext context, Throwable error, ProtoExceptionHolder holder) {
                    if (error instanceof SoReadTimeoutException) {
                        notifications.incrementAndGet();
                        holder.clear();
                    }
                    return ProtoStatus.Next;
                }
            });
        }, this.server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
    }

    private static void notifyIdle(VirtualPipe pipe) {
        ((SoContextService) pipe.channel().getContext()).notifyRcvChannelException(pipe.channel().getChannelId(), false, new SoReadTimeoutException("read-idle test"));
    }
}
