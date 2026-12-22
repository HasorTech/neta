/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class PipelineClosedHandlerFlowTest extends PipelineClosedHandlerTestSupport {
    @Test
    public void receiveRetryStopsAfterCloseAndReleasesLateOutput() throws Exception {
        verifyUnwind(true, ProtoStatus.Retry);
    }

    @Test
    public void sendRetryStopsAfterCloseAndReleasesLateOutput() throws Exception {
        verifyUnwind(false, ProtoStatus.Retry);
    }

    @Test
    public void receiveNextStopsAfterCloseAndReleasesLateOutput() throws Exception {
        verifyUnwind(true, ProtoStatus.Next);
    }

    @Test
    public void sendNextStopsAfterCloseAndReleasesLateOutput() throws Exception {
        verifyUnwind(false, ProtoStatus.Next);
    }

    @Test
    public void terminalChainRejectsNewCallbacksAndClosesOnlyOnce() throws Throwable {
        NetManager manager = new NetManager();
        AtomicInteger calls = new AtomicInteger();
        AtomicInteger closed = new AtomicInteger();
        ByteBuf incoming = ByteBuf.wrap(new byte[] { 1 });
        ByteBuf outgoing = ByteBuf.wrap(new byte[] { 2 });

        ProtoContextCapture pipeline = new ProtoContextCapture();

        try {
            NetChannel channel = manager.connectSync(new VrtSocketAddress(1), pipeline.wrap(ctx -> ctx.addLast("observe", new ProtoDuplex<Object, Object, Object, Object>() {
                @Override
                public void onInit(String name, int rcvSize, int sndSize, ProtoContext context) {
                    calls.incrementAndGet();
                }

                @Override
                public void onActive(ProtoContext context) {
                    calls.incrementAndGet();
                }

                @Override
                public ProtoStatus onMessage(ProtoContext context, boolean receive, ProtoRcvQueue<Object> rcvUp, ProtoSndQueue<Object> rcvDown, ProtoRcvQueue<Object> sndUp, ProtoSndQueue<Object> sndDown) {
                    calls.incrementAndGet();
                    return ProtoStatus.Next;
                }

                @Override
                public boolean onEvent(ProtoContext context, SoEvent event, boolean receive) {
                    calls.incrementAndGet();
                    return true;
                }

                @Override
                public void onClose(ProtoContext context) {
                    if (closed.incrementAndGet() == 1) {
                        ProtoContextService service = (ProtoContextService) context;
                        service.getChainRoot().onClose(service);
                    }
                }
            })), VrtSoConfig.asServer());

            channel.closeNow();
            int before = calls.get();
            channel.protoStack.onClose(pipeline.service());
            channel.protoStack.onInit(pipeline.service());
            channel.protoStack.onActive(pipeline.service());
            channel.protoStack.onRcv(pipeline.service(), null, new Object[] { incoming }, null);
            channel.protoStack.endInput(pipeline.service());
            SoEvent event = SoEventObject.of(channel, String.class, "late");
            assertFalse(channel.protoStack.onRcvEvent(pipeline.service(), null, event));
            assertFalse(channel.protoStack.onSndEvent(pipeline.service(), null, event));
            assertThrows(SoCloseException.class, () -> channel.protoStack.onSnd(pipeline.service(), null, new Object[] { outgoing }, null));
            assertEquals(before, calls.get());
            assertEquals(1, closed.get(), "including reentrant close");
            assertEquals(0, incoming.refCnt());
            assertEquals(1, outgoing.refCnt(), "rejected sends remain caller-owned");
        } finally {
            manager.shutdown();
            if (incoming.refCnt() > 0) {
                incoming.release();
            }
            outgoing.release();
        }
    }

    @Test
    public void directReceiveReleasesUndeliveredOutputWhenRecoveryCloses() throws Throwable {
        NetManager manager = new NetManager();
        ByteBuf output = ByteBuf.wrap(new byte[] { 1 });
        AtomicInteger calls = new AtomicInteger();
        VrtSoConfig config = VrtSoConfig.asServer();
        config.setRcvSlotSize(1);

        ProtoContextCapture pipeline = new ProtoContextCapture();

        try {
            NetChannel channel = manager.connectSync(new VrtSocketAddress(1), pipeline.wrap(ctx -> ctx.addLastDecoder("produce", new ProtoHandler<Object, ByteBuf>() {
                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Object> src, ProtoSndQueue<ByteBuf> dst) {
                    if (calls.incrementAndGet() == 1) {
                        src.skipMessage(src.queueSize());
                        assertTrue(dst.offerMessage(output));
                    } else {
                        context.getChannel().closeNow();
                    }
                    return ProtoStatus.Next;
                }
            })), config);
            ChainResult result = channel.protoStack.onRcvDirect(pipeline.service(), null, new Object[] { new Object() }, null);
            assertEquals(2, calls.get());
            assertEquals(0, result.dataSize());
            assertEquals(0, output.refCnt());
        } finally {
            manager.shutdown();
            if (output.refCnt() > 0) {
                output.release();
            }
        }
    }

    @Test
    public void heldWireOutputIsReleasedWhenPipelineForcesClose() throws Throwable {
        NetManager manager = new NetManager();
        ByteBuf output = ByteBuf.wrap(new byte[] { 1 });

        ProtoContextCapture pipeline = new ProtoContextCapture();

        try {
            NetChannel channel = manager.connectSync(new VrtSocketAddress(1), pipeline.wrap(ctx -> ctx.addLast("produce", (ProtoDuplex<Object, Object, Object, ByteBuf>) (context, receive, rcvUp, rcvDown, sndUp, sndDown) -> {
                if (receive && rcvUp.hasMore()) {
                    rcvUp.skipMessage(rcvUp.queueSize());
                    assertTrue(rcvDown.offerMessage(new Object()));
                    assertTrue(sndDown.offerMessage(output));
                    context.getChannel().closeNow();
                }
                return ProtoStatus.Next;
            })), VrtSoConfig.asServer());

            ChainResult result = channel.protoStack.onRcv(pipeline.service(), null, new Object[] { new Object() }, null);
            assertEquals(0, result.dataSize());
            assertEquals(0, output.refCnt());
        } finally {
            manager.shutdown();
            if (output.refCnt() > 0) {
                output.release();
            }
        }
    }

    @Test
    public void acceptedBatchSurvivesChannelClose() throws Throwable {
        NetManager manager = new NetManager();
        ByteBuf first = ByteBuf.wrap(new byte[] { 1 });
        ByteBuf second = ByteBuf.wrap(new byte[] { 2 });
        AtomicInteger deliveries = new AtomicInteger();

        ProtoContextCapture pipeline = new ProtoContextCapture();

        try {
            NetChannel channel = manager.connectSync(new VrtSocketAddress(1), pipeline::capture, VrtSoConfig.asServer());
            channel.subscribe(p -> p.isInbound() && p.isSuccess(), p -> {
                deliveries.incrementAndGet();
                ((ByteBuf) p.getData()).release();
            });
            channel.protoStack.onRcv(pipeline.service(), null, new Object[] { first, second }, null);

            channel.closeNow();
            channel.whenEventsDelivered().orTimeout(3, java.util.concurrent.TimeUnit.SECONDS).join();
            assertEquals(2, deliveries.get());
            assertEquals(0, first.refCnt());
            assertEquals(0, second.refCnt());
        } finally {
            manager.shutdown();
            if (first.refCnt() > 0) {
                first.release();
            }
            if (second.refCnt() > 0) {
                second.release();
            }
        }
    }
}
