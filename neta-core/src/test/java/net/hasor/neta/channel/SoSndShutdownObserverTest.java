/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.neta.bytebuf.ByteBuf;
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

@ParameterizedClass(name = "error={0}/explicitCause={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("cases")
public class SoSndShutdownObserverTest {
    public static Collection<Object[]> cases() {
        return Arrays.asList(new Object[] { false, false }, new Object[] { false, true }, new Object[] { true, false }, new Object[] { true, true });
    }

    private final boolean   error;
    private final Throwable cause;

    public SoSndShutdownObserverTest(boolean error, boolean explicitCause) {
        this.error = error;
        this.cause = explicitCause ? new IllegalStateException("transport failure") : null;
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void purgeCompletesAllSendsDespiteThrowingObservers() {
        SoSndContext context = new SoSndContext();
        List<BasicFuture<NetChannel>> results = new ArrayList<>();
        List<ByteBuf> buffers = new ArrayList<>();
        AtomicInteger notified = new AtomicInteger();

        try {
            enqueue(context, results, buffers, notified);
            context.purge(this.cause);
            assertDrained(context, results, buffers, notified);
        } finally {
            drainForCleanup(context);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void transportPurgeDoesNotPreventProtocolCleanupAndCloseCompletion() throws Throwable {
        NetManager manager = new NetManager();
        AtomicInteger protocolCloses = new AtomicInteger(), notified = new AtomicInteger();
        List<BasicFuture<NetChannel>> results = new ArrayList<>();
        List<ByteBuf> buffers = new ArrayList<>();
        ByteBuf input = ByteBuf.wrap(new byte[] { 7 });
        VrtChannel channel = null;
        ProtoContextCapture pipeline = new ProtoContextCapture();

        try {
            channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), pipeline.wrap(ctx -> ctx.addLastDecoder("held-input", new ProtoHandler<ByteBuf, ByteBuf>() {
                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                    return ProtoStatus.Stop;
                }

                @Override
                public void onClose(ProtoContext context) {
                    protocolCloses.incrementAndGet();
                }
            })), VrtSoConfig.asServer());

            channel.receiveData(input);
            NetChannel connection = channel;
            enqueue(connection.wContext, results, buffers, notified);
            ((SoContextService) manager.getContext()).doCloseChannel(connection, "observer test close", this.cause);

            assertDrained(connection.wContext, results, buffers, notified);
            assertEquals(1, protocolCloses.get());
            assertTrue(input.isFree());
            assertTrue(connection.closeFuture.isDone());
            assertNull(manager.getContext().findChannel(connection.getChannelId()));
        } finally {
            // Failed negative runs must not leave the unvisited queue or protocol input behind.
            if (channel != null) {
                NetChannel connection = channel;
                drainForCleanup(connection.wContext);
                if (!input.isFree()) {
                    connection.protoStack.onClose(pipeline.service());
                }
            } else {
                input.release();
            }
            manager.shutdown();
        }
    }

    private void enqueue(SoSndContext context, List<BasicFuture<NetChannel>> results, List<ByteBuf> buffers, AtomicInteger notified) {
        for (int i = 0; i < 16; i++) {
            ByteBuf buffer = ByteBuf.wrap(new byte[] { (byte) i });
            BasicFuture<NetChannel> future = new BasicFuture<>();
            future.onFailed(done -> {
                notified.incrementAndGet();
                if (this.error) {
                    throw new AssertionError("send observer error");
                }

                throw new IllegalStateException("send observer exception");
            });
            results.add(future);
            buffers.add(buffer);
            context.offer(new SoSndData(1, new Object[] { buffer }, future, null));
        }
    }

    private void assertDrained(SoSndContext context, List<BasicFuture<NetChannel>> results, List<ByteBuf> buffers, AtomicInteger notified) {
        assertEquals(results.size(), notified.get());
        assertTrue(context.isEmpty());
        assertFalse(context.hasPendingData());
        for (BasicFuture<NetChannel> future : results) {
            assertTrue(future.isDone());
            if (this.cause != null) {
                assertSame(this.cause, future.getCause());
            } else {
                assertInstanceOf(SoUnfinishedSndException.class, future.getCause());
            }
        }
        for (ByteBuf buffer : buffers)
            assertTrue(buffer.isFree());
    }

    private static void drainForCleanup(SoSndContext context) {
        SoSndData data;
        while ((data = context.popData()) != null) {
            try {
                data.failed(new IllegalStateException("test cleanup"));
            } catch (Throwable ignored) {
            }
        }
    }
}
