/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "request={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1DecoderBackpressureTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { true }, new Object[] { false });
    }

    private final boolean request;

    public Http1DecoderBackpressureTest(boolean request) {
        this.request = request;
    }

    @Test
    public void fullOutputQueueDoesNotConsumeInput() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta)) {
                ByteBuf input = ascii(initialLine() + "Content-Length: 0\r\n\r\n");
                h.src.offerMessage(input);
                h.dst.offerMessage(new DefaultHttpContent(ByteBuf.EMPTY));
                int available = input.readableBytes();
                assertEquals(ProtoStatus.Next, h.run());
                assertEquals(available, input.readableBytes());
                assertNull(h.state().currentMessage);
                assertFalse(h.state().failed);
            }
        });
    }

    @Test
    public void oneSlotOutputResumesFixedAndChunkedPipelinesWithoutLoss() throws Throwable {
        for (boolean chunked : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                try (Harness h = new Harness(neta)) {
                    String fields = chunked ? "Transfer-Encoding: chunked\r\n" : "Content-Length: 3\r\n";
                    String payload = chunked ? "3\r\nabc\r\n0\r\nX-End: yes\r\n\r\n" : "abc";
                    ByteBuf input = ascii((initialLine() + "Host: example.test\r\n" + fields + "\r\n" + payload).repeat(2));
                    h.src.offerMessage(input);
                    StringBuilder body = new StringBuilder();
                    int starts = 0;
                    int endings = 0;
                    int trailers = 0;
                    int passes = 0;
                    ProtoStatus status;
                    do {
                        assertTrue(++passes < 32, "decoder failed to make bounded progress");
                        status = h.run();
                        assertFalse(h.state().failed);

                        while (h.dst.hasMore()) {
                            HttpObject part = h.dst.takeMessage();
                            try {
                                if (part instanceof HttpRequest || part instanceof HttpResponse) {
                                    starts++;
                                }
                                if (part instanceof HttpContent) {
                                    body.append(contentText((HttpContent) part));
                                }
                                if (part instanceof LastHttpContent) {
                                    endings++;
                                }
                                if (part instanceof TrailerHttpHeaders) {
                                    assertEquals("yes", ((HttpHeaders) part).getString("X-End"));
                                    trailers++;
                                }
                            } finally {
                                // A published start line may be released before its headers arrive.
                                part.release();
                            }
                        }
                    } while (h.src.hasMore() || h.state().decoderPhase != HttpContextImpl.DecodePhase.READ_INITIAL);

                    assertEquals(ProtoStatus.Next, status);
                    assertEquals(2, starts);
                    assertEquals(2, endings);
                    assertEquals(chunked ? 2 : 0, trailers);
                    assertEquals("abcabc", body.toString());
                    assertFalse(h.src.hasMore());
                    assertTrue(input.isFree());
                }
            });
        }
    }

    @Test
    public void oneSlotInputConsumesPartialChunkLinesAndDelimiters() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta)) {
                String wire = initialLine() + "Host: example.test\r\nTransfer-Encoding: chunked\r\n\r\n" + "3;tag=\"a;b\"\r\nabc\r\n2\r\nde\r\n0\r\nX-End: yes\r\n\r\n";
                StringBuilder body = new StringBuilder();
                int endings = 0;
                int trailers = 0;

                for (int i = 0; i < wire.length(); i++) {
                    ByteBuf fragment = ascii(wire.substring(i, i + 1));
                    assertTrue(h.src.offerMessage(fragment));
                    int passes = 0;
                    while (true) {
                        assertTrue(++passes < 16, "no bounded progress at byte " + i);
                        assertEquals(ProtoStatus.Next, h.run());
                        assertFalse(h.state().failed);
                        if (!h.dst.hasMore()) {
                            break;
                        }

                        HttpObject part = h.dst.takeMessage();
                        try {
                            if (part instanceof HttpContent) {
                                body.append(contentText((HttpContent) part));
                            }
                            if (part instanceof LastHttpContent) {
                                endings++;
                            }
                            if (part instanceof TrailerHttpHeaders) {
                                assertEquals("yes", ((HttpHeaders) part).getString("X-End"));
                                trailers++;
                            }
                        } finally {
                            part.release();
                        }
                    }

                    assertFalse(h.src.hasMore(), "input slot still occupied at byte " + i);
                    assertTrue(fragment.isFree());
                }

                assertEquals("abcde", body.toString());
                assertEquals(1, endings);
                assertEquals(1, trailers);
                assertEquals(HttpContextImpl.DecodePhase.READ_INITIAL, h.state().decoderPhase);
            }
        });
    }

    @Test
    public void realPipelineDrainsOneSlotAggregatorAndAutomaticallyResumes() throws Throwable {
        for (boolean chunked : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                    ProtoConfig bounded = new ProtoConfig();
                    bounded.setRcvSlotSize(1);
                    ctx.addLastDecoder("decoder", this.request ? new HttpRequestDecoder() : new HttpResponseDecoder());
                    ctx.addLastDecoder("aggregator", bounded, this.request ? new HttpRequestAggregator() : new HttpResponseAggregator());
                }, this.request ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
                String fields = chunked ? "Transfer-Encoding: chunked\r\n" : "Content-Length: 3\r\n";
                String payload = chunked ? "3\r\nabc\r\n0\r\nX-End: yes\r\n\r\n" : "abc";
                List<HttpObject> out = receiveAndIntBound(pipe, ascii((initialLine() + "Host: example.test\r\n" + fields + "\r\n" + payload).repeat(2)));

                try {
                    assertTrue(pipe.channelInboundErrors().isEmpty());
                    assertEquals(2, out.size());
                    for (HttpObject full : out) {
                        assertEquals("abc", contentText((HttpContent) full));
                        if (chunked) {
                            assertNull(((HttpHeaders) full).getString("X-End"));
                            TrailerHttpHeaders trailers = full instanceof FullHttpRequest ? ((FullHttpRequest) full).trailingHeaders() : ((FullHttpResponse) full).trailingHeaders();
                            assertEquals("yes", trailers.getString("X-End"));
                        }
                    }
                } finally {
                    free(out);
                    pipe.channel().closeNow();
                }
            });
        }
    }

    private String initialLine() {
        return this.request ? "POST /bounded HTTP/1.1\r\n" : "HTTP/1.1 200 OK\r\n";
    }

    private static String contentText(HttpContent part) {
        ByteBuf content = part.content();
        return content.getString(0, content.readableBytes(), StandardCharsets.US_ASCII);
    }

    private class Harness implements AutoCloseable {
        private final ProtoHandler<ByteBuf, HttpObject> decoder = request ? new HttpRequestDecoder() {
            @Override
            public void onInit(String name, int poolSize, ProtoContext ctx) {
                super.onInit(name, poolSize, ctx);
                context = ctx;
            }
        } : new HttpResponseDecoder() {
            @Override
            public void onInit(String name, int poolSize, ProtoContext ctx) {
                super.onInit(name, poolSize, ctx);
                context = ctx;
            }
        };
        private final ProtoQueue<ByteBuf>               src     = new ProtoQueue<>(1);
        private final ProtoQueue<HttpObject>            dst     = new ProtoQueue<>(1);
        private final VirtualPipe                       pipe;
        private       ProtoContext                      context;

        private Harness(NetManager neta) throws Throwable {
            this.pipe = openVirtualPipe(neta, ctx -> ctx.addLastDecoder("decoder", this.decoder), request ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
            assertNotNull(this.context);
        }

        private HttpContextImpl.DecodeState<?> state() {
            HttpContextImpl http = this.context.context(HttpContextImpl.class);
            return request ? http.req : http.resp;
        }

        private ProtoStatus run() throws Throwable {
            return this.decoder.onMessage(this.context, this.src, this.dst);
        }

        @Override
        public void close() {
            this.pipe.channel().closeNow();
            this.src.clearAndRelease();
            this.dst.clearAndRelease();
        }
    }
}
