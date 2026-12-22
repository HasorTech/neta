/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.channel.routing.ProtoRoutingDataSelector;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import static org.junit.jupiter.api.Assertions.*;

abstract class PipelineClosedHandlerTestSupport {
    final void verifyErrorCallback(boolean receive, boolean close) throws Exception {
        NetManager manager = new NetManager();
        AtomicInteger errors = new AtomicInteger();
        AtomicInteger closed = new AtomicInteger();
        AtomicInteger messages = new AtomicInteger();
        IllegalStateException failure = new IllegalStateException("message callback failure");

        try {
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), ctx -> {
                ProtoHandler<Object, Object> handler = new ProtoHandler<Object, Object>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Object> src, ProtoSndQueue<Object> dst) {
                        if (!src.hasMore()) {
                            return ProtoStatus.Next;
                        }

                        src.skipMessage(src.queueSize());
                        messages.incrementAndGet();
                        if (close) {
                            context.getChannel().closeNow();
                        }
                        throw failure;
                    }

                    @Override
                    public ProtoStatus onError(ProtoContext context, Throwable error, ProtoExceptionHolder holder) {
                        errors.incrementAndGet();
                        holder.clear();
                        return ProtoStatus.Abort;
                    }

                    @Override
                    public void onClose(ProtoContext context) {
                        closed.incrementAndGet();
                    }
                };
                if (receive) {
                    ctx.addLastDecoder("throw", handler);
                } else {
                    ctx.addLastEncoder("throw", handler);
                }
            }, VrtSoConfig.asServer());
            if (receive) {
                channel.receiveData(new Object());
            } else {
                net.hasor.cobble.concurrent.future.Future<?> result = channel.sendData(new Object());
                WriteRetryTestHelper.awaitCompletion(result);
                if (close) {
                    assertSame(failure, result.getCause(), "the original send failure must remain visible");
                }
            }

            assertEquals(1, messages.get());
            assertEquals(close ? 1 : 0, closed.get());
            assertEquals(close ? 0 : 1, errors.get(), "closed handlers cannot process another error callback");
        } finally {
            manager.shutdown();
        }
    }

    final void verifyUnwind(boolean receive, ProtoStatus status) throws Exception {
        NetManager manager = new NetManager();
        AtomicInteger calls = new AtomicInteger();
        AtomicInteger closed = new AtomicInteger();
        ByteBuf output = ByteBuf.wrap(new byte[] { 1 });

        try {
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), ctx -> {
                ProtoHandler<Object, ByteBuf> handler = new ProtoHandler<Object, ByteBuf>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Object> src, ProtoSndQueue<ByteBuf> dst) {
                        if (calls.incrementAndGet() != 1) {
                            return ProtoStatus.Abort;
                        }

                        src.skipMessage(src.queueSize());
                        context.getChannel().closeNow();
                        // This already-running callback still holds the root output queue.
                        if (!dst.offerMessage(output)) {
                            output.release();
                        }
                        return status;
                    }

                    @Override
                    public void onClose(ProtoContext context) {
                        closed.incrementAndGet();
                    }
                };
                if (receive) {
                    ctx.addLastDecoder("close", handler);
                } else {
                    ctx.addLastEncoder("close", handler);
                }
            }, VrtSoConfig.asServer());
            if (receive) {
                channel.receiveData(new Object());
            } else {
                WriteRetryTestHelper.awaitCompletion(channel.sendData(new Object()));
            }
            manager.shutdown();

            assertEquals(1, calls.get(), "no retry after terminal cleanup");
            assertEquals(1, closed.get());
            assertEquals(0, output.refCnt(), "late queue-owned output released on unwind");
        } finally {
            manager.shutdown();
            if (output.refCnt() > 0) {
                output.release();
            }
        }
    }

    final void verifyEventClose(boolean receive) throws Throwable {
        NetManager manager = new NetManager();
        AtomicInteger events = new AtomicInteger();

        ProtoContextCapture pipeline = new ProtoContextCapture();

        try {
            NetChannel channel = manager.connectSync(new VrtSocketAddress(1), pipeline.wrap(ctx -> {
                for (String name : new String[] { "first", "second" }) {
                    ctx.addLast(name, new ProtoDuplex<Object, Object, Object, Object>() {
                        @Override
                        public ProtoStatus onMessage(ProtoContext context, boolean rcv, ProtoRcvQueue<Object> rcvUp, ProtoSndQueue<Object> rcvDown, ProtoRcvQueue<Object> sndUp, ProtoSndQueue<Object> sndDown) {
                            return ProtoStatus.Next;
                        }

                        @Override
                        public boolean onEvent(ProtoContext context, SoEvent event, boolean rcv) {
                            events.incrementAndGet();
                            context.getChannel().closeNow();
                            return true;
                        }
                    });
                }
            }), VrtSoConfig.asServer());
            SoEvent event = SoEventObject.of(channel, String.class, "close");
            boolean propagated = receive ? channel.protoStack.onRcvEvent(pipeline.service(), null, event) : channel.protoStack.onSndEvent(pipeline.service(), null, event);
            assertFalse(propagated);
            assertEquals(1, events.get());
        } finally {
            manager.shutdown();
        }
    }

    final void verify(boolean explicit) throws Exception {
        verify(explicit, "root");
    }

    final void verify(boolean explicit, String topology) throws Exception {
        verify(explicit, topology, true);
    }

    final void verify(boolean explicit, String topology, boolean receive) throws Exception {
        NetManager manager = new NetManager();
        AtomicBoolean closed = new AtomicBoolean();
        AtomicInteger lateCalls = new AtomicInteger();
        AtomicInteger remaining = new AtomicInteger(2);
        List<ByteBuf> retained = new ArrayList<>();
        ProtoConfig oneSlot = new ProtoConfig();
        oneSlot.setRcvSlotSize(1);
        oneSlot.setSndSlotSize(1);
        try {
            ProtoInitializer initialize = ctx -> {
                ProtoHandler<Object, ByteBuf> buffered = new ProtoHandler<Object, ByteBuf>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Object> src, ProtoSndQueue<ByteBuf> dst) {
                        if (closed.get()) {
                            lateCalls.incrementAndGet();
                        }
                        src.skipMessage(src.queueSize());
                        if (dst.hasSlot() && remaining.getAndDecrement() > 0) {
                            ByteBuf output = ByteBuf.wrap(new byte[] { 1 });
                            retained.add(output.retain());
                            assertTrue(dst.offerMessage(output));
                        }
                        return ProtoStatus.Next;
                    }

                    @Override
                    public void onClose(ProtoContext context) {
                        closed.set(true);
                    }
                };
                ProtoHandler<ByteBuf, Object> reject = new ProtoHandler<ByteBuf, Object>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<Object> dst) {
                        if (closed.get()) {
                            return ProtoStatus.Abort;
                        }

                        if (src.hasMore()) {
                            src.skipMessage(1);
                            if (explicit) {
                                TestReceiveEvent.publish(context);
                            }
                            context.getChannel().closeNow();
                        }
                        return ProtoStatus.Abort;
                    }
                };
                if (receive) {
                    ctx.addLastDecoder("buffered", buffered);
                    ctx.addLastDecoder("reject", oneSlot, reject);
                } else {
                    ctx.addLastEncoder("reject", oneSlot, reject);
                    ctx.addLastEncoder("buffered", buffered);
                }
            };
            if (StringUtils.equals(topology, "partition") || StringUtils.equals(topology, "nested")) {
                ProtoInitializer child = initialize;
                initialize = ctx -> {
                    ProtoPartitionDuplex<Object, ByteBuf> partition = new ProtoPartitionDuplex<>((context, kind, value) -> PartitionKey.newKey("one"));
                    partition.configDuplexer(null, child, null);
                    ctx.addLast("partition", oneSlot, partition);
                };
            }
            if (StringUtils.equals(topology, "route") || StringUtils.equals(topology, "nested")) {
                ProtoInitializer child = initialize;
                initialize = ctx -> {
                    ProtoRoutingDuplex<Object, ByteBuf> route = new ProtoRoutingDuplex<>((ProtoRoutingDataSelector<Object, ByteBuf>) (context, src, dst) -> "one");
                    route.addBranch("one", child);
                    ctx.addLast("route", oneSlot, route);
                };
            }
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), initialize, VrtSoConfig.asServer());
            if (receive) {
                channel.receiveData(new Object());
            } else {
                WriteRetryTestHelper.awaitCompletion(channel.sendData(new Object()));
            }
            manager.shutdown();

            assertTrue(closed.get());
            assertEquals(0, lateCalls.get(), "recovery invoked a handler after its cleanup");
            for (ByteBuf buffer : retained)
                assertEquals(1, buffer.refCnt());
        } finally {
            manager.shutdown();
            for (ByteBuf buffer : retained) {
                while (buffer.refCnt() > 1)
                    buffer.release();
                buffer.release();
            }
        }
    }
}
