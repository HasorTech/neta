/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.BasicByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "request={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("roles")
public class Http1EncoderBackpressureTest extends AbstractHttpTest {
    public static Collection<Object[]> roles() {
        return Arrays.asList(new Object[] { true }, new Object[] { false });
    }

    private final boolean request;

    public Http1EncoderBackpressureTest(boolean request) {
        this.request = request;
    }

    @Test
    public void oneSlotPreservesFullFixedChunkedAndTrailerMessages() throws Throwable {
        autoCloseNeta(neta -> {
            for (int framing = 0; framing < 3; framing++) {
                for (String content : new String[] { "", "abc", "b".repeat(40000) }) {
                    try (Harness h = new Harness(neta, 1)) {
                        ByteBuf body = ascii(content);
                        h.src.offerMessage(full(body, framing));

                        assertEquals(expected(content, framing), drain(h));
                        assertEquals(0, body.refCnt());
                        assertTrue(h.src.hasSlot());
                    }
                }
            }
        });
    }

    @Test
    public void blockedOutputKeepsSourceCapacityAndCloseReleasesAllBuffers() throws Throwable {
        autoCloseNeta(neta -> {
            long before = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
            ByteBuf body = ascii("abc");

            try (Harness h = new Harness(neta, 1)) {
                h.src.offerMessage(full(body, 2));
                h.run();

                assertEquals(1, h.dst.queueSize());
                assertFalse(h.src.hasSlot());
                assertEquals(1, body.refCnt());
                long blocked = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
                ByteBuf first = h.dst.peekMessage();

                for (int i = 0; i < 10; i++) {
                    h.run();
                    assertSame(first, h.dst.peekMessage());
                    assertFalse(h.src.hasSlot());
                    assertEquals(blocked, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
                }
                HttpObject rejected = full(ByteBuf.EMPTY, 0);
                try {
                    assertFalse(h.src.offerMessage(rejected));
                } finally {
                    rejected.release();
                }

                h.pipe.channel().closeNow();

                assertTrue(h.src.hasSlot());
                assertEquals(0, body.refCnt());
            }

            assertEquals(before, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
        });
    }

    @Test
    public void twoQueuedMessagesCannotInterleaveWhileDraining() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta, 2)) {
                ByteBuf first = ascii("first");
                ByteBuf second = ascii("second");
                h.src.offerMessage(full(first, 2));
                h.src.offerMessage(full(second, 1));

                assertEquals(expected("first", 2) + expected("second", 1), drain(h));
                assertEquals(0, first.refCnt());
                assertEquals(0, second.refCnt());
                assertEquals(2, h.src.slotSize());
            }
        });
    }

    @Test
    public void stagedChunkedBodyAndTrailersResumeInWireOrder() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta, 1)) {
                HttpHeaders fields = new DefaultLastHttpHeaders();
                if (request) {
                    fields.addHeader(HttpHeaderNames.HOST, "example.test");
                }
                fields.addHeader(HttpHeaderNames.TRANSFER_ENCODING, "chunked");
                HttpObject[] parts = { start(), fields, new DefaultHttpContent(ascii("abc")), new DefaultHttpContent(ByteBuf.EMPTY), new DefaultHttpContent(ascii("def")), new DefaultTrailerHttpHeaders().addHeader("X-End", "yes"), new DefaultLastHttpContent(ByteBuf.EMPTY) };
                StringBuilder wire = new StringBuilder();

                for (HttpObject part : parts) {
                    assertTrue(h.src.offerMessage(part));

                    wire.append(drain(h));
                }

                assertEquals(startLine() + hostLine() + "transfer-encoding: chunked\r\n\r\n3\r\nabc\r\n3\r\ndef\r\n0\r\nX-End: yes\r\n\r\n", wire.toString());
            }
        });
    }

    @Test
    public void invalidFullTrailersPublishNoPrefixEvenWithOneSlot() throws Throwable {
        autoCloseNeta(neta -> {
            long before = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
            try (Harness h = new Harness(neta, 1)) {
                ByteBuf body = ascii("abc");
                HttpObject message = full(body, 2);
                trailers(message).setHeader("X-End", "yes\r\nInjected: true");
                h.src.offerMessage(message);
                try {
                    h.encoder.onMessage(h.context, h.src, h.dst);
                    fail("invalid trailer did not fail");
                } catch (HttpProtocolException expected) {
                    assertFalse(h.dst.hasMore());
                    assertTrue(h.src.hasSlot());
                    assertEquals(0, body.refCnt());
                }
            }

            assertEquals(before, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
        });
    }

    @Test
    public void zeroOutputTerminalCanFinishBehindAFullDestination() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta, 1)) {
                h.src.offerMessage(start());
                h.run();
                h.dst.clearAndRelease();
                HttpHeaders fields = new DefaultLastHttpHeaders();
                if (request) {
                    fields.addHeader(HttpHeaderNames.HOST, "example.test");
                }
                fields.addHeader(HttpHeaderNames.CONTENT_LENGTH, "0");
                h.src.offerMessage(fields);
                h.run();

                assertEquals(1, h.dst.queueSize());
                assertTrue(h.src.offerMessage(new DefaultLastHttpContent(ByteBuf.EMPTY)));
                h.run();

                assertTrue(h.src.hasSlot());
                assertEquals(1, h.dst.queueSize());
            }
        });
    }

    @Test
    public void productionPipelineResumesWithoutAnExtraFlushOrMessage() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ProtoConfig bounded = new ProtoConfig();
                bounded.setSndSlotSize(1);
                ctx.addLastEncoder("bounded", bounded, (context, src, dst) -> {
                    while (src.hasMore() && dst.hasSlot()) {
                        dst.offerMessage(src.takeMessage());
                    }
                    return ProtoStatus.Next;
                });
                ctx.addLastEncoder("http", request ? new HttpRequestEncoder() : new HttpResponseEncoder());
            }, request ? VrtSoConfig.asClient() : VrtSoConfig.asServer());

            ByteBuf body = ascii("b".repeat(40000));

            pipe.channel().sendData(full(body, 2)).get(3, TimeUnit.SECONDS);
            List<ByteBuf> output = drainQueue(pipe.channelOutbound());
            try {
                StringBuilder wire = new StringBuilder();
                for (ByteBuf part : output) {
                    wire.append(part.getString(0, part.readableBytes(), StandardCharsets.US_ASCII));
                }

                assertEquals(expected("b".repeat(40000), 2), wire.toString());
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
            } finally {
                free(output);
                pipe.channel().closeNow();
            }

            assertEquals(0, body.refCnt());
        });
    }

    @Test
    public void aFullDestinationDoesNotAllocateOrConsumeTheStartLine() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta, 1)) {
                HttpObject line = start();
                h.src.offerMessage(line);
                h.dst.offerMessage(ascii("occupied"));
                long before = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
                for (int i = 0; i < 10; i++) {
                    h.run();
                    assertSame(line, h.src.peekMessage());
                    assertEquals(before, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
                }
                h.dst.clearAndRelease();
                assertEquals(startLine(), drain(h));
            }
        });
    }

    @Test
    public void transparentPayloadWaitsForCapacityAndTransfersWithoutCopying() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta, 1)) {
                h.context.context(HttpContextImpl.class).switchTransparentMode(true);
                ByteBuf body = ascii("raw-payload");
                HttpByteBuf message = new DefaultHttpByteBuf(body);
                h.src.offerMessage(message);
                h.dst.offerMessage(ascii("occupied"));
                h.run();

                assertSame(message, h.src.peekMessage());
                assertSame(body, message.content());
                assertEquals(1, body.refCnt());
                h.dst.clearAndRelease();
                h.run();

                assertSame(body, h.dst.peekMessage());
                assertTrue(h.src.hasSlot());
                assertNull(message.content());
                h.dst.clearAndRelease();
                assertEquals(0, body.refCnt());
            }
        });
    }

    @Test
    public void bulkOutputRetainsTheOriginalBodyAndReleasesEveryBuffer() throws Throwable {
        autoCloseNeta(neta -> {
            for (int framing = 0; framing < 3; framing++) {
                long before = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
                long bytes = ByteBufAllocator.DEFAULT.metric().totalActiveBytes();

                try (Harness h = new Harness(neta, 1, 8)) {
                    ByteBuf body = ascii("abc");
                    h.src.offerMessage(full(body, framing));
                    h.run();

                    assertTrue(h.src.hasSlot());
                    assertEquals(1, body.refCnt());
                    assertTrue(h.dst.peekMessage(h.dst.queueSize()).stream().anyMatch(part -> part == body));
                    h.dst.clearAndRelease();
                    assertEquals(0, body.refCnt());
                }

                assertEquals(before, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
                assertEquals(bytes, ByteBufAllocator.DEFAULT.metric().totalActiveBytes());
            }
        });
    }

    @Test
    public void allocationFailureReleasesTransferredBodiesInBothOutputPaths() throws Throwable {
        for (int slots : new int[] { 1, 8 }) {
            for (int allocation = 1; allocation <= 5; allocation++) {
                FailingAllocator allocator = new FailingAllocator();
                NetConfig config = new NetConfig();
                config.setBufAllocator(allocator);
                NetManager neta = new NetManager(config);
                try (Harness h = new Harness(neta, 1, slots)) {
                    ByteBuf body = ascii("abc");
                    h.src.offerMessage(full(body, 2));
                    long before = allocator.metric().totalActiveAllocations();
                    allocator.remaining = allocation - 1;
                    try {
                        h.encoder.onMessage(h.context, h.src, h.dst);
                        fail("allocation " + allocation + " did not fail");
                    } catch (OutOfMemoryError expected) {
                        assertEquals("injected allocation failure", expected.getMessage());
                        assertEquals(0, body.refCnt());
                        assertTrue(h.src.hasSlot());
                        assertFalse(h.dst.hasMore());
                        assertEquals(before, allocator.metric().totalActiveAllocations());
                    } finally {
                        allocator.remaining = -1;
                    }
                } finally {
                    neta.shutdown();
                }
            }
        }
    }

    @Test
    public void modeSwitchPreservesAlreadyEncodedOutputBeforeRawData() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta, 2)) {
                ByteBuf body = ascii("abc");
                h.src.offerMessage(full(body, 2));
                h.run();
                assertEquals(1, body.refCnt());

                h.context.context(HttpContextImpl.class).switchTransparentMode(true);
                assertEquals(1, h.src.slotSize());

                h.src.offerMessage(new DefaultHttpByteBuf(ascii("raw")));

                assertEquals(expected("abc", 2) + "raw", drain(h));
                assertEquals(0, body.refCnt());
            }
        });
    }

    private HttpObject start() {
        return request ? new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/") : new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK);
    }

    private HttpObject full(ByteBuf body, int framing) {
        HttpHeaders message = request ? new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/", body) : new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, body);
        if (request) {
            message.addHeader(HttpHeaderNames.HOST, "example.test");
        }
        if (framing == 0) {
            message.addHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(body.readableBytes()));
        } else {
            message.addHeader(HttpHeaderNames.TRANSFER_ENCODING, "chunked");
        }
        if (framing == 2) {
            trailers(message).addHeader("X-End", "yes");
        }
        return message;
    }

    private HttpHeaders trailers(HttpObject message) {
        return request ? ((FullHttpRequest) message).trailingHeaders() : ((FullHttpResponse) message).trailingHeaders();
    }

    private String startLine() {
        return request ? "POST / HTTP/1.1\r\n" : "HTTP/1.1 200 OK\r\n";
    }

    private String hostLine() {
        return request ? "host: example.test\r\n" : "";
    }

    private String expected(String body, int framing) {
        String prefix = startLine() + hostLine();
        if (framing == 0) {
            return prefix + "content-length: " + body.length() + "\r\n\r\n" + body;
        }

        String chunk = StringUtils.isEmpty(body) ? "" : Integer.toHexString(body.length()) + "\r\n" + body + "\r\n";
        return prefix + "transfer-encoding: chunked\r\n" + (framing == 2 ? "trailer: X-End\r\n" : "") + "\r\n" + chunk + "0\r\n" + (framing == 2 ? "X-End: yes\r\n" : "") + "\r\n";
    }

    private String drain(Harness h) throws Throwable {
        StringBuilder wire = new StringBuilder();
        for (int i = 0; i < 32; i++) {
            h.run();
            assertTrue(h.dst.queueSize() <= 1);

            ByteBuf output = h.dst.takeMessage();
            if (output != null) {
                try {
                    wire.append(output.getString(0, output.readableBytes(), StandardCharsets.US_ASCII));
                } finally {
                    output.release();
                }
            }
            if (h.src.slotSize() == h.src.getCapacity()) {
                return wire.toString();
            }
        }

        fail("encoder never drained its source");
        return null;
    }

    private final class Harness implements AutoCloseable {
        private final ProtoQueue<HttpObject>            src;
        private final ProtoQueue<ByteBuf>               dst;
        private       ProtoContext                      context;
        private final ProtoHandler<HttpObject, ByteBuf> encoder = request ? new HttpRequestEncoder() {
            @Override
            public void onInit(String name, int size, ProtoContext context) {
                super.onInit(name, size, context);
                Harness.this.context = context;
            }
        } : new HttpResponseEncoder() {
            @Override
            public void onInit(String name, int size, ProtoContext context) {
                super.onInit(name, size, context);
                Harness.this.context = context;
            }
        };
        private final VirtualPipe                       pipe;

        private Harness(NetManager neta, int capacity) throws Throwable {
            this(neta, capacity, 1);
        }

        private Harness(NetManager neta, int capacity, int outputCapacity) throws Throwable {
            this.src = new ProtoQueue<>(capacity);
            this.dst = new ProtoQueue<>(outputCapacity);
            this.pipe = openVirtualPipe(neta, ctx -> ctx.addLastEncoder("http", encoder), request ? VrtSoConfig.asClient() : VrtSoConfig.asServer());
            assertNotNull(this.context);
        }

        private void run() throws Throwable {
            assertEquals(ProtoStatus.Next, this.encoder.onMessage(this.context, this.src, this.dst));
        }

        @Override
        public void close() {
            this.pipe.channel().closeNow();
            this.src.clearAndRelease();
            this.dst.clearAndRelease();
        }
    }

    private static final class FailingAllocator extends BasicByteBufAllocator {
        private int remaining = -1;

        private FailingAllocator() {
            super(false, 256, 256);
        }

        @Override
        public ByteBuf buffer(int capacity) {
            if (remaining == 0) {
                throw new OutOfMemoryError("injected allocation failure");
            }

            if (remaining > 0) {
                remaining--;
            }
            return super.buffer(capacity);
        }

        @Override
        public boolean isDirect() {
            return false;
        }

        @Override
        public ByteBuffer jvmBuffer(int capacity) {
            return ByteBuffer.allocate(capacity);
        }
    }
}
