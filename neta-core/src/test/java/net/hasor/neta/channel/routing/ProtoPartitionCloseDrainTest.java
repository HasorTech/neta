/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.routing;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvData;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoRcvQueueView;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "nesting={0},oneSlot={1},view={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class ProtoPartitionCloseDrainTest {
    private static final PartitionKey KEY = PartitionKey.newKey(1);

    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (String nesting : new String[] { "direct", "routing", "partition" }) {
            for (boolean one : new boolean[] { false, true }) {
                for (boolean view : new boolean[] { false, true }) {
                    result.add(new Object[] { nesting, one, view });
                }
            }
        }

        return result;
    }

    private final String  nesting;
    private final boolean oneSlot;
    private final boolean view;

    public ProtoPartitionCloseDrainTest(String nesting, boolean oneSlot, boolean view) {
        this.nesting = nesting;
        this.oneSlot = oneSlot;
        this.view = view;
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void requestedCloseWaitsForUnconsumedInputAndOwnedViews() throws Exception {
        try (Exchange exchange = new Exchange()) {
            exchange.pauseReceive = true;
            exchange.channel.receiveData(1);
            exchange.channel.fireEvent(Close.class, new Close());
            exchange.assertOpen();
            exchange.pauseReceive = false;
            TestReceiveEvent.publish(exchange.consumer);

            exchange.assertClosed();
            assertEquals(List.of(1), exchange.received);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void terminalEventDoesNotOvertakeAnIntermediateInputQueue() throws Exception {
        try (Exchange exchange = new Exchange()) {
            exchange.channel.receiveData(1);
            exchange.pauseUpstream = true;
            exchange.closeOnPublication = true;
            exchange.channel.receiveData(2);

            exchange.assertOpen();
            assertEquals(List.of(1), exchange.received);
            exchange.pauseUpstream = false;
            TestReceiveEvent.publish(exchange.upstream);

            exchange.assertClosed();
            assertEquals(List.of(1, 2), exchange.received);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void reentrantEventsCannotCloseTheActiveCallback() throws Exception {
        try (Exchange exchange = new Exchange()) {
            exchange.closeInsideConsumer = true;
            exchange.channel.receiveData(1);

            exchange.assertClosed();
            assertEquals(List.of(1), exchange.received);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void reentrantEventsCannotCloseADirectContextSend() throws Exception {
        try (Exchange exchange = new Exchange()) {
            exchange.channel.receiveData(1);
            exchange.closeInsideConsumer = true;
            exchange.consumer.sendData(2).get();
            exchange.closeInsideConsumer = false;
            exchange.channel.flush().get();

            exchange.assertClosed();
            assertEquals(List.of(2), exchange.sent);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void reentrantEventsCannotCloseADirectContextFlush() throws Exception {
        try (Exchange exchange = new Exchange()) {
            exchange.channel.receiveData(1);
            exchange.pauseSend = true;
            exchange.channel.sendData(2).get();
            exchange.closeInsideConsumer = true;
            exchange.pauseSend = false;
            exchange.consumer.flush().get();
            exchange.closeInsideConsumer = false;
            exchange.channel.flush().get();

            exchange.assertClosed();
            assertEquals(List.of(2), exchange.sent);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void requestedCloseWaitsForSendQueuesAndOwnedViews() throws Exception {
        try (Exchange exchange = new Exchange()) {
            exchange.channel.receiveData(1);
            exchange.pauseSend = true;
            exchange.channel.sendData(2).get();
            exchange.channel.fireEvent(Close.class, new Close());
            exchange.assertOpen();
            exchange.pauseSend = false;
            exchange.consumer.flush().get();
            exchange.channel.fireEvent(Close.class, new Close());

            exchange.assertClosed();
            assertEquals(List.of(2), exchange.sent);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void forcedCloseStillDiscardsUnconsumedInputImmediately() throws Exception {
        try (Exchange exchange = new Exchange()) {
            exchange.pauseReceive = true;
            exchange.channel.receiveData(1);

            assertTrue(exchange.control.closePartition(KEY));
            exchange.assertClosed();
            assertTrue(exchange.received.isEmpty());
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void finishedInputStillWaitsForChildQueuesAndExplicitClose() throws Exception {
        try (Exchange exchange = new Exchange()) {
            assertFalse(exchange.control.finishInput(KEY));
            assertFalse(exchange.control.requestClose(KEY));

            exchange.pauseReceive = true;
            exchange.channel.receiveData(1);
            assertFalse(exchange.control.isInputFinished(KEY));
            assertTrue(exchange.control.finishInput(KEY));
            assertTrue(exchange.control.isInputFinished(KEY));
            assertFalse(exchange.control.isClose(KEY));
            exchange.channel.fireEvent(Close.class, new Close());
            exchange.assertOpen();

            exchange.pauseReceive = false;
            TestReceiveEvent.publish(exchange.consumer);
            exchange.assertClosed();
            assertEquals(List.of(1), exchange.received);
        }
    }

    @Test
    @Timeout(10)
    public void requestedCloseWaitsForDeferredEofAfterTheLastMessage() throws Throwable {
        try (Exchange exchange = new Exchange()) {
            exchange.channel.receiveData(1);
            exchange.channel.notifyInputClosed();
            assertNotNull(exchange.endInput);
            assertTrue(exchange.control.requestClose(KEY));

            // The queue is empty, but the consumer has not finished its EOF callback.
            exchange.channel.flush().get(3, TimeUnit.SECONDS);
            exchange.assertOpen();

            exchange.endInput.complete(null);
            exchange.assertClosed();
            assertEquals(List.of(1), exchange.received);
        }
    }

    private final class Exchange implements AutoCloseable {
        final NetManager      manager  = new NetManager();
        final List<Integer>   received = new ArrayList<>();
        final List<Integer>   sent     = new ArrayList<>();
        final List<Throwable> errors   = new ArrayList<>();
        final AtomicInteger   created  = new AtomicInteger();
        final AtomicInteger   closed   = new AtomicInteger();
        final VrtChannel      channel;
        CompletableFuture<Void> endInput;
        ProtoPartitionControl   control;
        ProtoContext            consumer;
        ProtoContext            upstream;
        boolean                 pauseReceive;
        boolean                 pauseSend;
        boolean                 pauseUpstream;
        boolean                 closeOnPublication;
        boolean                 closeInsideConsumer;

        private Exchange() throws Exception {
            ProtoConfig config = new ProtoConfig();
            if (oneSlot) {
                config.setRcvSlotSize(1);
                config.setSndSlotSize(1);
            }
            ProtoInitializer leaf = ctx -> ctx.addLast("consumer", config, new ProtoDuplex<Integer, Integer, Integer, Integer>() {
                @Override
                public void onInit(String name, int rcv, int snd, ProtoContext context) {
                    consumer = context;
                    created.incrementAndGet();
                }

                @Override
                public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<Integer> rcvUp, ProtoSndQueue<Integer> rcvDown, ProtoRcvQueue<Integer> sndUp, ProtoSndQueue<Integer> sndDown) throws Throwable {
                    ProtoRcvQueue<Integer> source = isRcv ? rcvUp : sndUp;
                    ProtoRcvQueueView<Integer> borrowed = null;
                    if (view) {
                        source.drainToQueue("held", -1);
                        borrowed = source.queueView("held");
                    }
                    if (isRcv ? pauseReceive : pauseSend) {
                        return ProtoStatus.Next;
                    }

                    List<Integer> values = borrowed == null ? source.takeMessage(-1) : borrowed.takeMessage(-1);
                    if (closeInsideConsumer && !values.isEmpty()) {
                        assertTrue(control.requestClose(KEY));

                        ((NetChannel) context.getChannel()).fireEvent(Close.class, new Close());
                        assertOpen();
                    }
                    (isRcv ? received : sent).addAll(values);
                    return ProtoStatus.Next;
                }

                @Override
                public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) {
                    if (isRcv && event.getData() instanceof SoInputCloseEvent input) {
                        endInput = input.defer();
                    }
                    return true;
                }

                @Override
                public void onClose(ProtoContext context) {
                    closed.incrementAndGet();
                }
            });
            this.channel = (VrtChannel) this.manager.connectSync(new VrtSocketAddress(1), ctx -> {
                ctx.addLastDecoder("publisher", config, (ProtoHandler<Integer, Integer>) (context, src, dst) -> {
                    while (src.hasMore() && dst.hasSlot()) {
                        assertTrue(dst.offerMessage(src.takeMessage()));
                        if (closeOnPublication) {
                            context.fireEventRcv(Close.class, new Close());
                        }
                    }
                    return ProtoStatus.Next;
                });
                ctx.addLastDecoder("upstream", config, new ProtoHandler<Integer, Integer>() {
                    @Override
                    public void onInit(String name, int size, ProtoContext context) {
                        upstream = context;
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) {
                        ProtoRcvData<Integer> source = src;
                        if (view) {
                            src.drainToQueue("held", -1);
                            source = src.queueView("held");
                        }
                        while (!pauseUpstream && source.hasMore() && dst.hasSlot()) {
                            assertTrue(dst.offerMessage(source.takeMessage()));
                        }

                        return ProtoStatus.Next;
                    }
                });
                ProtoHelper.typed(Integer.class, Integer.class).nextPartition("parts", config, (context, kind, data) -> data instanceof SoEvent ? PartitionKey.defaultKey() : KEY, parts -> {
                    control = parts.control();
                    parts.byDefault(branch -> branch.addLastDecoder("lifecycle", new ProtoHandler<Integer, Integer>() {
                        @Override
                        public boolean onEvent(ProtoContext context, SoEvent event) {
                            if (event.getData() instanceof Close) {
                                assertTrue(control.requestClose(KEY));
                            }
                            return true;
                        }

                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) {
                            return ProtoStatus.Next;
                        }
                    })).byInitializer(branch -> {
                        if (StringUtils.equals("routing", nesting)) {
                            branch.addLast("nested", config, ProtoHelper.<Integer, Integer>typedRoutingAsDefault("leaf", leaf).build());
                        } else if (StringUtils.equals("partition", nesting)) {
                            ProtoHelper.typed(Integer.class, Integer.class).nextPartition("nested", config, (context, kind, data) -> KEY, inner -> inner.byInitializer(leaf)).build().config(branch);
                        } else {
                            leaf.config(branch);
                        }
                    });
                }).build().config(ctx);
            }, VrtSoConfig.asServer());
            this.channel.subscribe(p -> p.getError() != null, SubscribeMode.SYNC, p -> this.errors.add(p.getError()));
        }

        private void assertOpen() {
            assertTrue(this.errors.isEmpty(), this.errors.toString());
            assertTrue(this.control.contains(KEY));
            assertEquals(1, this.created.get());
            assertEquals(0, this.closed.get());
        }

        private void assertClosed() {
            assertTrue(this.errors.isEmpty(), this.errors.toString());
            assertFalse(this.control.contains(KEY));
            assertFalse(this.control.isInputFinished(KEY));
            assertEquals(1, this.created.get());
            assertEquals(1, this.closed.get());
        }

        @Override
        public void close() throws Exception {
            this.manager.shutdown();
        }
    }

    private static final class Close {
    }
}
