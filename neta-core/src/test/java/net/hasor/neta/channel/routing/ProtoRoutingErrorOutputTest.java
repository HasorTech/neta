/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.routing;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "depth={0},consume={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class ProtoRoutingErrorOutputTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (int depth = 0; depth < 3; depth++)
            for (boolean consume : new boolean[] { false, true })
                result.add(new Object[] { depth, consume });

        return result;
    }

    private final int     depth;
    private final boolean consume;

    public ProtoRoutingErrorOutputTest(int depth, boolean consume) {
        this.depth = depth;
        this.consume = consume;
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void receiveErrorPreservesEncodedBranchOutput() throws Throwable {
        verify(true, false, false, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void sendErrorPreservesEncodedBranchOutput() throws Throwable {
        verify(false, false, false, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void receiveErrorOutputResumesAfterBackpressure() throws Throwable {
        verify(true, true, false, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void sendErrorOutputResumesAfterBackpressure() throws Throwable {
        verify(false, true, false, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closeReleasesBlockedReceiveErrorOutput() throws Throwable {
        verify(true, true, true, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closeReleasesBlockedSendErrorOutput() throws Throwable {
        verify(false, true, true, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void receiveErrorCallbackCloseReleasesOutput() throws Throwable {
        verify(true, false, false, true);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void sendErrorCallbackCloseReleasesOutput() throws Throwable {
        verify(false, false, false, true);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void receiveErrorPreservesOutputBatch() throws Throwable {
        verify(true, false, false, false, 3, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void sendErrorPreservesOutputBatch() throws Throwable {
        verify(false, false, false, false, 3, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void receiveErrorBatchResumesAfterBackpressure() throws Throwable {
        verify(true, true, false, false, 3, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void sendErrorBatchResumesAfterBackpressure() throws Throwable {
        verify(false, true, false, false, 3, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closeReleasesBlockedReceiveErrorBatch() throws Throwable {
        verify(true, true, true, false, 3, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closeReleasesBlockedSendErrorBatch() throws Throwable {
        verify(false, true, true, false, 3, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void receiveErrorSubscriberCloseReleasesOutput() throws Throwable {
        verify(true, false, false, false, 3, true);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void sendErrorSubscriberCloseReleasesOutput() throws Throwable {
        verify(false, false, false, false, 3, true);
    }

    private void verify(boolean receive, boolean blocked, boolean closeBlocked, boolean closeInCallback) throws Throwable {
        verify(receive, blocked, closeBlocked, closeInCallback, 1, false);
    }

    private void verify(boolean receive, boolean blocked, boolean closeBlocked, boolean closeInCallback, int outputCount, boolean closeInSubscriber) throws Throwable {
        NetManager manager = new NetManager();
        ByteBuf response = ByteBuf.wrap(new byte[] { 7 });
        SoException failure = receive ? new SoRcvException("injected receive failure") : new SoSndException("injected send failure");
        List<Integer> wire = new ArrayList<>();
        List<Throwable> errors = new ArrayList<>();
        AtomicBoolean open = new AtomicBoolean(!blocked);
        ProtoInitializer initializer = stack -> stack.addLast("responder", new ProtoDuplex<ByteBuf, ByteBuf, ByteBuf, ByteBuf>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<ByteBuf> rcvDown, ProtoRcvQueue<ByteBuf> sndUp, ProtoSndQueue<ByteBuf> sndDown) {
                ProtoRcvQueue<ByteBuf> source = isRcv ? rcvUp : sndUp;
                while (source.hasMore()) {
                    ByteBuf input = source.takeMessage();
                    try {
                        if (input.getUInt8(0) == 2) {
                            assertEquals(receive, isRcv);
                            for (int i = 0; i < outputCount; i++)
                                assertTrue(sndDown.offerMessage(response.retain()));
                            SoContextService service = (SoContextService) context.getSoContext();
                            long channel = context.getChannel().getChannelId();
                            if (receive) {
                                service.notifyRcvChannelException(channel, false, failure);
                            } else {
                                service.notifySndChannelException(channel, false, failure);
                            }
                        }
                    } finally {
                        input.release();
                    }
                }

                return ProtoStatus.Next;
            }

            @Override
            public ProtoStatus onError(ProtoContext context, boolean isRcv, Throwable error, ProtoExceptionHolder holder) {
                if (isRcv == receive) {
                    assertSame(failure, error);

                    if (closeInCallback) {
                        context.getChannel().closeNow();
                    }
                    if (consume) {
                        holder.clear();
                        return ProtoStatus.Stop;
                    }
                }
                return ProtoStatus.Next;
            }
        });

        for (int i = 0; i < this.depth; i++) {
            ProtoInitializer child = initializer;
            initializer = stack -> {
                ProtoRoutingDuplex<ByteBuf, ByteBuf> route = new ProtoRoutingDuplex<>((ProtoRoutingDataSelector<ByteBuf, ByteBuf>) (context, src, dst) -> "selected");
                route.addBranch("selected", child);
                stack.addLast("route", route);
            };
        }
        ProtoInitializer child = initializer;
        ProtoInitializer gated = stack -> {
            ProtoConfig limits = new ProtoConfig();
            limits.setSndSlotSize(1);
            stack.addLastEncoder("wire-gate", limits, (context, src, dst) -> {
                if (open.get()) {
                    while (src.hasMore() && dst.hasSlot())
                        assertTrue(dst.offerMessage(src.takeMessage()));
                }
                return ProtoStatus.Next;
            });
            if (this.depth == 0 && outputCount > 1) {
                // Flat pipelines need a batch staging queue before the single-slot wire gate.
                stack.addLastEncoder("batch-staging", (context, src, dst) -> {
                    while (src.hasMore() && dst.hasSlot())
                        assertTrue(dst.offerMessage(src.takeMessage()));
                    return ProtoStatus.Next;
                });
            }
            child.config(stack);
        };

        try {
            VrtSoConfig config = VrtSoConfig.asServer();
            config.setAsynchronous(false);
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), gated, config);
            CompletableFuture<Void> submitted = new CompletableFuture<>();
            channel.subscribe(payload -> {
                if (!payload.isSuccess()) {
                    errors.add(payload.getError());
                    if (closeInSubscriber) {
                        submitted.orTimeout(3, TimeUnit.SECONDS).join();
                        channel.closeNow();
                    }
                } else if (payload.isOutbound()) {
                    wire.add((int) ((ByteBuf) payload.getData()).getUInt8(0));
                }
            });
            channel.receiveData(ByteBuf.wrap(new byte[] { 1 }));
            if (receive) {
                channel.receiveData(ByteBuf.wrap(new byte[] { 2 }));
            } else {
                // The virtual write completes its Future before releasing the encoded buffers.
                WriteRetryTestHelper.onWorker(channel, () -> channel.sendData(ByteBuf.wrap(new byte[] { 2 })));
            }
            if (blocked) {
                assertTrue(wire.isEmpty(), wire.toString());
                assertEquals(1 + outputCount, response.refCnt(), "blocked output lost its owner before close");
                if (!closeBlocked) {
                    open.set(true);
                    WriteRetryTestHelper.onWorker(channel, channel::flush).get(3, TimeUnit.SECONDS);
                }
            }
            // Let the async subscriber close only after the virtual transport owns the batch.
            submitted.complete(null);
            if (!closeInSubscriber || consume) {
                channel.closeNow();
            }
            channel.whenEventsDelivered().get(5, TimeUnit.SECONDS);
            assertTrue(channel.isClose());
            assertEquals(1, response.refCnt(), "encoded output was detached without an owner");
            boolean closedBeforeSend = closeBlocked || closeInCallback;
            assertEquals(closedBeforeSend ? List.of() : java.util.Collections.nCopies(outputCount, 7), wire);
            if (!closeInCallback) {
                assertEquals(consume ? List.of() : List.of(failure), errors);
            }
        } finally {
            manager.shutdown();
            if (response.refCnt() > 0) {
                response.release(response.refCnt());
            }
        }
    }
}
