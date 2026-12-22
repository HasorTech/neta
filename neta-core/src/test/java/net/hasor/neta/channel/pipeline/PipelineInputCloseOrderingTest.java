/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.pipeline;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.ProtoRoutingDataSelector;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class PipelineInputCloseOrderingTest extends PipelineInputCloseTestSupport {
    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void stopDuringFinalRoundStillAllowsOrderedDownstreamEof() throws Throwable {
        AtomicBoolean closing = new AtomicBoolean();
        AtomicInteger downstreamEnds = new AtomicInteger();
        var subscribed = new LinkedBlockingQueue<SoInputCloseEvent>();

        try (Fixture fixture = new Fixture(ctx -> {
            ctx.addLastDecoder("stop", new ProtoHandler<Object, Object>() {
                @Override
                public boolean onEvent(ProtoContext context, SoEvent event) {
                    if (event.getData() instanceof SoInputCloseEvent) {
                        closing.set(true);
                    }
                    return true;
                }

                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Object> src, ProtoSndQueue<Object> dst) {
                    while (src.hasMore() && dst.hasSlot())
                        dst.offerMessage(src.takeMessage());
                    return closing.get() ? ProtoStatus.Stop : ProtoStatus.Next;
                }
            });
            ctx.addLastDecoder("sink", new ProtoHandler<Object, Object>() {
                @Override
                public boolean onEvent(ProtoContext context, SoEvent event) {
                    if (event.getData() instanceof SoInputCloseEvent) {
                        downstreamEnds.incrementAndGet();
                    }
                    return true;
                }

                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Object> src, ProtoSndQueue<Object> dst) {
                    src.skipMessage(src.queueSize());
                    return ProtoStatus.Next;
                }
            });
        })) {
            fixture.channel.getContext().subscribeEvent(payload -> payload.getEvent().getEventType() == SoInputCloseEvent.class, payload -> {
                SoInputCloseEvent event = (SoInputCloseEvent) payload.getEvent().getData();
                assertSame(fixture.channel, payload.getSource());
                assertEquals(1, downstreamEnds.get());
                subscribed.add(event);
            });
            fixture.receive(7);
            fixture.channel.shutdownInput().get(3, TimeUnit.SECONDS);

            assertTrue(subscribed.poll(3, TimeUnit.SECONDS).isLocal());
            fixture.channel.notifyInputClosed();
            fixture.channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
            assertTrue(subscribed.isEmpty());
            assertEquals(1, downstreamEnds.get());
        }
    }

    @Test
    public void virtualDirectionalShutdownKeepsLocalOutputUsable() throws Throwable {
        AtomicInteger localEnds = new AtomicInteger();
        AtomicInteger sent = new AtomicInteger();
        java.util.concurrent.CountDownLatch closed = new java.util.concurrent.CountDownLatch(1);

        try (Fixture fixture = new Fixture(ctx -> ctx.addLastDecoder("observe", new ProtoHandler<Object, Object>() {
            @Override
            public boolean onEvent(ProtoContext context, SoEvent event) {
                if (event.getData() instanceof SoInputCloseEvent) {
                    assertTrue(((SoInputCloseEvent) event.getData()).isLocal());
                    localEnds.incrementAndGet();
                }
                return true;
            }

            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Object> src, ProtoSndQueue<Object> dst) throws Throwable {
                src.skipMessage(src.queueSize());
                return ProtoStatus.Next;
            }
        }))) {
            fixture.channel.onClose(ignored -> closed.countDown());
            fixture.channel.subscribe(p -> p.isOutbound() && p.isSuccess(), p -> sent.incrementAndGet());
            fixture.channel.shutdownInput().get(3, TimeUnit.SECONDS);
            assertTrue(fixture.channel.isHalfClosed());

            net.hasor.neta.bytebuf.ByteBuf ignored = net.hasor.neta.bytebuf.ByteBuf.wrap(new byte[] { 1 });
            fixture.channel.receiveData(ignored);
            fixture.channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
            assertEquals(0, ignored.refCnt());

            fixture.channel.sendData(net.hasor.neta.bytebuf.ByteBuf.wrap(new byte[] { 2 })).get(3, TimeUnit.SECONDS);
            fixture.channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
            assertEquals(1, sent.get());

            fixture.channel.shutdownOutput().get(3, TimeUnit.SECONDS);

            assertTrue(closed.await(3, TimeUnit.SECONDS));
            assertEquals(1, localEnds.get());
        }
    }

    @Test
    public void inputEventCanCloseTheChannelWithoutReenteringDisposedHandlers() throws Throwable {
        AtomicInteger messages = new AtomicInteger();
        AtomicInteger disposed = new AtomicInteger();

        try (Fixture fixture = new Fixture(ctx -> ctx.addLastDecoder("close-on-eof", new ProtoHandler<Integer, Integer>() {
            @Override
            public boolean onEvent(ProtoContext context, SoEvent event) {
                if (event.getData() instanceof SoInputCloseEvent) {
                    context.getChannel().closeNow();
                }
                return true;
            }

            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) throws Throwable {
                messages.incrementAndGet();
                return ProtoStatus.Next;
            }

            @Override
            public void onClose(ProtoContext context) {
                disposed.incrementAndGet();
            }
        }))) {
            fixture.channel.notifyInputClosed();
            fixture.channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
            assertEquals(0, messages.get());
            assertEquals(1, disposed.get());
        }
    }

    @Test
    public void protocolDeclaredEndWaitsForDownstreamWithoutTransportEof() throws Throwable {
        for (boolean routed : new boolean[] { false, true }) {
            AtomicBoolean open = new AtomicBoolean();
            List<Integer> values = new ArrayList<>();
            ProtoHandler<Integer, Integer> consumer = new ProtoHandler<>() {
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

                private ProtoStatus processMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) {
                    if (open.get()) {
                        values.addAll(src.takeMessage(-1));
                    }
                    return ProtoStatus.Next;
                }

                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) throws Throwable {
                    if (!this.inputClosing) {
                        return this.processMessage(context, src, dst);
                    }

                    this.processMessage(context, src, dst);
                    if (!(src.hasMore())) {
                        context.fireEventRcv(SoInputCloseEvent.class, SoInputCloseEvent.INSTANCE);
                    }
                    return ProtoStatus.Next;
                }
            };

            try (Fixture fixture = new Fixture(ctx -> {
                ctx.addLastDecoder("protocol-end", (context, src, dst) -> {
                    while (src.hasMore() && dst.hasSlot()) {
                        dst.offerMessage(src.takeMessage());
                    }
                    if (!(src.hasMore())) {
                        context.fireEventRcv(SoInputCloseEvent.class, SoInputCloseEvent.INSTANCE);
                    }
                    return ProtoStatus.Next;
                });
                if (routed) {
                    ProtoRoutingDuplex<Integer, Integer> route = new ProtoRoutingDuplex<>((ProtoRoutingDataSelector<Integer, Integer>) (context, src, dst) -> "one");
                    route.addBranch("one", child -> child.addLastDecoder("consumer", oneSlot(), consumer));
                    ctx.addLast("route", route);
                } else {
                    ctx.addLastDecoder("consumer", oneSlot(), consumer);
                }
            })) {
                fixture.channel.receiveData(7);
                fixture.channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
                assertFalse(fixture.channel.isClose());
                assertFalse(fixture.channel.isInputClosed(), "protocol input is still draining");
                assertTrue(values.isEmpty());

                open.set(true);
                fixture.channel.receiveData();
                fixture.channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();

                assertEquals(List.of(7), values);
                assertTrue(fixture.channel.isHalfClosed(), "completed protocol input is observable before transport EOF");
            }
        }
    }

    @Test
    public void finalOutputPrecedesDownstreamEofWithOneSlotQueues() throws Throwable {
        List<Integer> values = new ArrayList<>();
        AtomicInteger ended = new AtomicInteger();
        Finisher source = new Finisher();

        try (Fixture fixture = new Fixture(ctx -> ctx.nextDecoder("source", oneSlot(), source).nextDecoder("sink", oneSlot(), sink(values, ended)))) {
            fixture.receive(1, 2, 3);
            fixture.channel.notifyInputClosed();
            fixture.channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();

            assertEquals(Arrays.asList(1, 2, 3, 99), values);
            assertEquals(1, ended.get());
            assertEquals(1, source.ends);
        }
    }

    @Test
    public void decoderEncoderPairForwardsEofOnlyToDecoder() throws Throwable {
        Finisher source = new Finisher();
        Finisher encoder = new Finisher();
        List<Integer> values = new ArrayList<>();
        AtomicInteger ended = new AtomicInteger();

        try (Fixture fixture = new Fixture(ctx -> ctx.nextDuplex("pair", source, encoder).nextDecoder("sink", oneSlot(), sink(values, ended)))) {
            fixture.channel.receiveData(7);
            fixture.channel.notifyInputClosed();
            fixture.channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();

            assertEquals(Arrays.asList(7, 99), values);
            assertEquals(1, source.ends);
            assertEquals(0, encoder.ends);
        }
    }
}
