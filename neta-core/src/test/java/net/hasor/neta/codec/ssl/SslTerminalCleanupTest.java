/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ssl;
import java.lang.ref.Reference;
import java.lang.ref.WeakReference;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.BasicByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "tls={0},direct={1},client={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class SslTerminalCleanupTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> values = new ArrayList<>();
        for (String protocol : new String[] { "TLSv1.2", "TLSv1.3" })
            for (boolean direct : new boolean[] { false, true })
                for (boolean client : new boolean[] { false, true })
                    values.add(new Object[] { protocol, direct, client });

        return values;
    }

    private final String  protocol;
    private final boolean direct;
    private final boolean client;

    public SslTerminalCleanupTest(String protocol, boolean direct, boolean client) {
        this.protocol = protocol;
        this.direct = direct;
        this.client = client;
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void forceCloseDetachesStagingFromRetainedSession() throws Throwable {
        checkClose(false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void gracefulCloseDetachesStagingFromRetainedSession() throws Throwable {
        checkClose(true);
    }

    private void checkClose(boolean graceful) throws Throwable {
        try (Pair pair = new Pair(null)) {
            pair.server.ready.get(5, TimeUnit.SECONDS);
            pair.client.ready.get(5, TimeUnit.SECONDS);
            Probe observed = pair.observed();
            SslContext context = observed.context;
            assertTrue(context.isReady());
            observed.assertStagingAllocated();
            if (graceful) {
                context.getChannel().close().get(5, TimeUnit.SECONDS);
            } else {
                context.getChannel().closeNow();
            }
            observed.closed.get(5, TimeUnit.SECONDS);
            synchronized (context.getChannel()) {
                observed.assertDetached();
                assertFalse(context.isReady());
                assertEquals(protocol, context.getProtocol());
                context.openSSL();
                context.closeSSL();
                context.getChannel().closeNow();

                assertFalse(context.isReady());
                observed.assertDetached();
            }
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closeInsideHandshakeStartDetachesAfterCallbackExit() throws Throwable {
        checkCallbackClose(SslHandshakePhaseEnum.START);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closeInsideHandshakeCompletionDetachesAfterCallbackExit() throws Throwable {
        checkCallbackClose(SslHandshakePhaseEnum.COMPLETE);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closedHandshakeCallbackFailureStillDetachesStaging() throws Throwable {
        try (Pair pair = new Pair(SslHandshakePhaseEnum.COMPLETE, true)) {
            Probe observed = pair.observed();
            observed.callback.get(5, TimeUnit.SECONDS);
            observed.closed.get(5, TimeUnit.SECONDS);
            synchronized (observed.context.getChannel()) {
                observed.assertDetached();
                assertFalse(observed.context.isReady());
            }
        }
    }

    private void checkCallbackClose(SslHandshakePhaseEnum phase) throws Throwable {
        try (Pair pair = new Pair(phase)) {
            Probe observed = pair.observed();
            observed.callback.get(5, TimeUnit.SECONDS);
            observed.closed.get(5, TimeUnit.SECONDS);
            synchronized (observed.context.getChannel()) {
                observed.assertDetached();
                assertFalse(observed.context.isReady());
            }
        }
    }

    private static final class StagingAllocator extends BasicByteBufAllocator {
        private final boolean                                      direct;
        private final ThreadLocal<List<WeakReference<ByteBuffer>>> receiver = new ThreadLocal<>();

        private StagingAllocator(boolean direct) {
            super(false, 4096, 4096);
            this.direct = direct;
        }

        @Override
        public boolean isDirect() {
            return this.direct;
        }

        @Override
        public ByteBuffer jvmBuffer(int capacity) {
            ByteBuffer buffer = this.direct ? ByteBuffer.allocateDirect(capacity) : ByteBuffer.allocate(capacity);
            List<WeakReference<ByteBuffer>> tracked = this.receiver.get();
            if (tracked != null) {
                assertEquals(this.direct, buffer.isDirect());
                assertTrue(buffer.capacity() > 0);
                tracked.add(new WeakReference<>(buffer));
            }
            return buffer;
        }
    }

    private final class Pair implements AutoCloseable {
        private final NetManager manager;
        private final Probe      server;
        private final Probe      client;

        private Pair(SslHandshakePhaseEnum closePhase) throws Throwable {
            this(closePhase, false);
        }

        private Pair(SslHandshakePhaseEnum closePhase, boolean failCallback) throws Throwable {
            StagingAllocator allocator = new StagingAllocator(direct);
            NetConfig config = new NetConfig();
            config.setBufAllocator(allocator);
            this.manager = new NetManager(config);
            this.server = new Probe(allocator, !SslTerminalCleanupTest.this.client ? closePhase : null, failCallback);
            this.client = new Probe(allocator, SslTerminalCleanupTest.this.client ? closePhase : null, failCallback);

            VrtSoConfig transport = VrtSoConfig.asDefault();
            transport.setAsynchronous(false);
            VrtSocketAddress address = new VrtSocketAddress(0, true);

            try {
                this.manager.bind(address, stack -> stack.addLast("tls", this.server), transport);
                this.manager.connectAsync(address, stack -> stack.addLast("tls", this.client), transport);
            } catch (Throwable failure) {
                close();
                throw failure;
            }
        }

        private Probe observed() {
            return SslTerminalCleanupTest.this.client ? this.client : this.server;
        }

        @Override
        public void close() throws Exception {
            this.manager.shutdown();
        }
    }

    private final class Probe extends SslDuplex {
        private final    StagingAllocator                allocator;
        private final    List<WeakReference<ByteBuffer>> staging  = new CopyOnWriteArrayList<>();
        private final    SslHandshakePhaseEnum           closePhase;
        private final    boolean                         failCallback;
        private final    CompletableFuture<Void>         ready    = new CompletableFuture<>();
        private final    CompletableFuture<Void>         callback = new CompletableFuture<>();
        private final    CompletableFuture<Void>         closed   = new CompletableFuture<>();
        private volatile SslContext                      context;

        private Probe(StagingAllocator allocator, SslHandshakePhaseEnum closePhase, boolean failCallback) {
            super(SoSslUtils.sslConfig(protocol));
            this.allocator = allocator;
            this.closePhase = closePhase;
            this.failCallback = failCallback;
        }

        @Override
        public void onInit(String name, int rcvSize, int sndSize, ProtoContext context) throws Throwable {
            super.onInit(name, rcvSize, sndSize, context);
            this.context = context.context(SslContext.class);
            context.getChannel().onClose(channel -> this.closed.complete(null));
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, boolean receive, ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<ByteBuf> rcvDown, ProtoRcvQueue<ByteBuf> sndUp, ProtoSndQueue<ByteBuf> sndDown) throws java.io.IOException {
            List<WeakReference<ByteBuffer>> previous = this.allocator.receiver.get();
            this.allocator.receiver.set(this.staging);
            try {
                return super.onMessage(context, receive, rcvUp, rcvDown, sndUp, sndDown);
            } finally {
                if (previous == null) {
                    this.allocator.receiver.remove();
                } else {
                    this.allocator.receiver.set(previous);
                }
            }
        }

        private void assertStagingAllocated() {
            long live = this.staging.stream().filter(reference -> !reference.refersTo(null)).count();
            assertEquals(4, live, "four TLS staging buffers should be present");
        }

        private void assertDetached() throws InterruptedException {
            try {
                for (int attempt = 0; attempt < 20 && this.hasStaging(); attempt++) {
                    System.gc();
                    if (this.hasStaging()) {
                        Thread.sleep(100);
                    }
                }
                assertFalse(this.hasStaging(), "retained SSL context still owns TLS staging");
            } finally {
                Reference.reachabilityFence(this.context);
            }
        }

        private boolean hasStaging() {
            return this.staging.stream().anyMatch(reference -> !reference.refersTo(null));
        }

        @Override
        public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) throws Throwable {
            if (event.getData() instanceof SslHandshakeEvent && ((SslHandshakeEvent) event.getData()).phase() == SslHandshakePhaseEnum.COMPLETE) {
                this.ready.complete(null);
            }
            if (event.getData() instanceof SslHandshakeEvent && ((SslHandshakeEvent) event.getData()).phase() == this.closePhase) {
                try {
                    this.assertStagingAllocated();
                    context.getChannel().closeNow();

                    System.gc();
                    this.assertStagingAllocated();
                    assertFalse(this.context.isReady());
                    this.callback.complete(null);
                } catch (Throwable failure) {
                    this.callback.completeExceptionally(failure);
                    throw failure;
                }
                if (this.failCallback) {
                    throw new AssertionError("injected closed handshake callback failure");
                }
            }
            return super.onEvent(context, event, isRcv);
        }
    }
}
