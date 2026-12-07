/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.aggregation;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.ProtoRoutingDataSelector;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "response={0}, http11={1}, routed={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class HttpAggregatorDrainTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> cases = new ArrayList<>();
        for (boolean response : new boolean[] { false, true }) {
            for (boolean http11 : new boolean[] { false, true }) {
                for (boolean routed : new boolean[] { false, true }) {
                    cases.add(new Object[] { response, http11, routed });
                }
            }
        }

        return cases;
    }

    private final boolean     response;
    private final HttpVersion version;
    private final boolean     routed;

    public HttpAggregatorDrainTest(boolean response, boolean http11, boolean routed) {
        this.response = response;
        this.version = http11 ? HttpVersion.HTTP_1_1 : HttpVersion.HTTP_1_0;
        this.routed = routed;
    }

    @Test
    public void coalescedMessagesReachAOneSlotConsumerWithoutAnotherRead() throws Throwable {
        for (boolean chunked : this.version == HttpVersion.HTTP_1_1 ? new boolean[] { false, true } : new boolean[] { false }) {
            try (Harness h = new Harness(true, true)) {
                h.channel.receiveData(wire(chunked));
                h.assertDelivered();
            }
        }
    }

    @Test
    public void fullMessagesPassThroughAOneSlotConsumerWithoutStalling() throws Throwable {
        try (Harness h = new Harness(false, true)) {
            h.channel.receiveData(full(0), full(1), full(2));
            h.assertDelivered();
        }
    }

    @Test
    public void blockedConsumerResumesWithoutAllocatingOnEveryRetry() throws Throwable {
        long initial = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
        try (Harness h = new Harness(true, false)) {
            h.channel.receiveData(wire(false));
            long blocked = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
            for (int i = 0; i < 100; i++) {
                h.channel.receiveData();
                assertTrue(h.bodies.isEmpty());
                assertEquals(blocked, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
                assertTrue(h.errors.isEmpty(), h.errors.toString());
            }
            h.open = true;
            h.channel.receiveData();
            h.assertDelivered();
        }

        assertEquals(initial, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
    }

    @Test
    public void inputCloseWaitsForBlockedAggregatesToDrain() throws Throwable {
        try (Harness h = new Harness(true, false)) {
            h.channel.receiveData(wire(false));
            h.channel.notifyInputClosed();

            assertFalse(h.channel.isClose(), "EOF discarded the queued messages");
            assertTrue(h.bodies.isEmpty());
            h.open = true;
            h.channel.receiveData();

            h.assertDelivered();
            assertTrue(h.channel.isHalfClosed(), "EOF did not finish after draining");
        }
    }

    @Test
    public void forceCloseReleasesBothPublishedAndPartiallyAggregatedMessages() throws Throwable {
        long initial = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
        ByteBuf source = wire(false);

        try (Harness h = new Harness(true, false)) {
            h.channel.receiveData(source);
            assertTrue(h.bodies.isEmpty());

            h.channel.closeNow();
            assertEquals(0, source.refCnt());
        }

        assertEquals(initial, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
    }

    private HttpObject full(int index) {
        ByteBuf body = ByteBuf.wrap(("body-" + index).getBytes(StandardCharsets.US_ASCII));
        return this.response ? new DefaultFullHttpResponse(this.version, HttpStatus.OK, body) : new DefaultFullHttpRequest(this.version, HttpMethod.POST, "/" + index, body);
    }

    private ByteBuf wire(boolean chunked) {
        StringBuilder wire = new StringBuilder();
        for (int i = 0; i < 3; i++) {
            wire.append(this.response ? this.version + " 200 OK\r\n" : "POST /" + i + " " + this.version + "\r\nHost: localhost\r\n");
            if (this.version == HttpVersion.HTTP_1_0) {
                wire.append("Connection: keep-alive\r\n");
            }
            wire.append(chunked ? "Transfer-Encoding: chunked\r\n\r\n6\r\nbody-" + i + "\r\n0\r\n\r\n" : "Content-Length: 6\r\n\r\nbody-" + i);
        }

        return ByteBuf.wrap(wire.toString().getBytes(StandardCharsets.US_ASCII));
    }

    private final class Harness implements AutoCloseable {
        private final NetManager      manager = new NetManager();
        private final List<String>    bodies  = new ArrayList<>();
        private final List<Throwable> errors  = new ArrayList<>();
        private final VrtChannel      channel;
        private       boolean         open;

        private Harness(boolean decode, boolean open) throws Throwable {
            this.open = open;
            ProtoConfig oneSlot = new ProtoConfig();
            oneSlot.setRcvSlotSize(1);
            ProtoInitializer initialize = ctx -> {
                if (decode) {
                    ctx.addLastDecoder("decode", response ? new HttpResponseDecoder() : new HttpRequestDecoder());
                }
                ctx.addLastDecoder("aggregate", response ? new HttpResponseAggregator() : new HttpRequestAggregator());
                ctx.addLastDecoder("consume", oneSlot, new ProtoHandler<HttpObject, Object>() {
                    private boolean inputClosing;

                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event) {
                        if (event.getData() instanceof SoInputCloseEvent) {
                            ((SoInputCloseEvent) event.getData()).defer();
                            this.inputClosing = true;
                            return false;
                        }
                        return true;
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) throws Throwable {
                        if (!this.inputClosing) {
                            return this.processMessage(context, src, dst);
                        }

                        this.processMessage(context, src, dst);
                        if (!(src.hasMore())) {
                            context.fireEventRcv(SoInputCloseEvent.class, SoInputCloseEvent.INSTANCE);
                        }
                        return ProtoStatus.Next;
                    }

                    private ProtoStatus processMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) {
                        if (!Harness.this.open) {
                            return ProtoStatus.Next;
                        }

                        while (src.hasMore()) {
                            HttpObject object = src.takeMessage();
                            try {
                                assertFalse(object.isBad());
                                assertTrue(response ? object instanceof FullHttpResponse : object instanceof FullHttpRequest);
                                HttpContent content = (HttpContent) object;
                                bodies.add(content.content().getString(content.content().readerIndex(), content.content().readableBytes(), StandardCharsets.US_ASCII));
                                assertEquals(version, response ? ((HttpResponse) object).protocolVersion() : ((HttpRequest) object).protocolVersion());
                                if (!response) {
                                    assertEquals("/" + (bodies.size() - 1), ((HttpRequest) object).uri());
                                }
                            } finally {
                                object.release();
                            }
                        }

                        return ProtoStatus.Next;
                    }
                });
            };
            if (routed) {
                ProtoInitializer child = initialize;
                initialize = ctx -> {
                    ProtoRoutingDuplex<Object, Object> route = new ProtoRoutingDuplex<>((ProtoRoutingDataSelector<Object, Object>) (context, src, dst) -> "http");
                    route.addBranch("http", child);
                    ctx.addLast("route", route);
                };
            }
            try {
                this.channel = (VrtChannel) this.manager.connectSync(new VrtSocketAddress(1), initialize, VrtSoConfig.asServer());
                this.channel.subscribe(payload -> !payload.isSuccess(), SubscribeMode.SYNC, payload -> this.errors.add(payload.getError()));
            } catch (Throwable failure) {
                this.manager.shutdown();
                throw failure;
            }
        }

        private void assertDelivered() {
            assertTrue(this.errors.isEmpty(), this.errors.toString());
            assertEquals(List.of("body-0", "body-1", "body-2"), this.bodies);
        }

        @Override
        public void close() throws IOException {
            this.manager.shutdown();
            assertTrue(this.errors.isEmpty(), this.errors.toString());
        }
    }
}
