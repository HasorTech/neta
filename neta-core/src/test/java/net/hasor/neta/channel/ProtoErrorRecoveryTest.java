/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "receiveError={0},receiveRecovery={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class ProtoErrorRecoveryTest {
    public static Collection<Object[]> parameters() {
        return List.of(new Object[] { false, false }, new Object[] { false, true }, new Object[] { true, false }, new Object[] { true, true });
    }

    private final boolean receiveError;
    private final boolean receiveRecovery;

    public ProtoErrorRecoveryTest(boolean receiveError, boolean receiveRecovery) {
        this.receiveError = receiveError;
        this.receiveRecovery = receiveRecovery;
    }

    @Test
    public void residualErrorIsNotRedispatchedByQueueRecovery() throws Throwable {
        verify(false);
    }

    @Test
    public void consumedErrorStillAllowsQueueRecovery() throws Throwable {
        verify(true);
    }

    @Test
    public void callbackFailureIsNotRedispatchedByQueueRecovery() throws Throwable {
        verify(false, 1);
        verify(false, 2);
    }

    @Test
    public void consumedCallbackFailureStillAllowsQueueRecovery() throws Throwable {
        verify(true, 1);
        verify(true, 2);
    }

    private void verify(boolean consume) throws Throwable {
        verify(consume, 0);
    }

    private void verify(boolean consume, int failurePass) throws Throwable {
        NetManager manager = new NetManager();
        IOException failure = new IOException("deliberate pipeline failure");
        AtomicBoolean scheduled = new AtomicBoolean();
        AtomicBoolean initialRecovery = new AtomicBoolean();
        AtomicInteger callbackPasses = new AtomicInteger();
        AtomicInteger errorCallbacks = new AtomicInteger();
        AtomicInteger recoveries = new AtomicInteger();
        List<Throwable> published = new ArrayList<>();

        ProtoContextCapture pipeline = new ProtoContextCapture();

        try {
            NetChannel channel = manager.connectSync(new VrtSocketAddress(0), pipeline.wrap(stack -> {
                stack.getChannel().subscribe(payload -> payload.getError() != null, payload -> published.add(payload.getError()));
                stack.addLast("observer", new ProtoDuplex<Object, Object, Object, Object>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, boolean receive, ProtoRcvQueue<Object> rcvUp, ProtoSndQueue<Object> rcvDown, ProtoRcvQueue<Object> sndUp, ProtoSndQueue<Object> sndDown) throws Throwable {
                        if (failurePass == 2 && receive && initialRecovery.compareAndSet(false, true)) {
                            ((ProtoContextService) context).registerRecovery(true);
                        }
                        if (failurePass > 0 && receive == receiveError && callbackPasses.incrementAndGet() == failurePass) {
                            throw failure;
                        }

                        if (scheduled.get() && receive == receiveRecovery) {
                            recoveries.incrementAndGet();
                        }
                        return ProtoStatus.Next;
                    }

                    @Override
                    public ProtoStatus onError(ProtoContext context, boolean receive, Throwable error, ProtoExceptionHolder holder) {
                        assertEquals(receiveError, receive);
                        assertSame(failure, error);
                        errorCallbacks.incrementAndGet();
                        if (scheduled.compareAndSet(false, true)) {
                            ((ProtoContextService) context).registerRecovery(receiveRecovery);
                        }
                        if (consume) {
                            holder.clear();
                        }
                        return ProtoStatus.Next;
                    }
                });
            }), VrtSoConfig.asServer());
            // Reusing the exception in a later explicit invocation must still publish that new failure.
            for (int invocation = 1; invocation <= 2; invocation++) {
                scheduled.set(false);
                initialRecovery.set(false);
                callbackPasses.set(0);
                int before = recoveries.get();
                synchronized (channel) {
                    ChainResult result = failurePass > 0 ? channel.protoStack.onRcv(pipeline.service(), null, null, null) : receiveError ? channel.protoStack.onRcv(pipeline.service(), null, null, failure) : channel.protoStack.onSnd(pipeline.service(), null, null, failure);
                    if (failurePass == 0 || receiveError) {
                        assertSame(consume ? null : failure, result.getError());
                    }
                }

                assertEquals(invocation, errorCallbacks.get(), "one error traversal per explicit invocation");
                channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
                assertEquals(consume ? 0 : invocation, published.size());
                if (consume) {
                    assertTrue(recoveries.get() > before, "handled errors must not suppress recovery");
                } else {
                    synchronized (channel) {
                        ChainResult resumed = channel.protoStack.onSnd(pipeline.service(), null, null, null);
                        assertNull(resumed.getError());
                    }
                    assertTrue(recoveries.get() > before, "a later healthy invocation must still recover pending work");
                    assertEquals(invocation, errorCallbacks.get());
                    assertEquals(invocation, published.size());
                }
            }
            for (Throwable error : published)
                assertSame(failure, error);

            assertFalse(channel.isClose());
        } finally {
            manager.shutdown();
        }
    }
}
