/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.ssl.SoSslUtils;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "server={0}, tls={1}, oneSlot={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class NetChannelTlsDrainTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> cases = new ArrayList<>();
        for (boolean server : new boolean[] { false, true }) {
            for (String protocol : new String[] { "TLSv1.2", "TLSv1.3" }) {
                for (boolean oneSlot : new boolean[] { false, true }) {
                    cases.add(new Object[] { server, protocol, oneSlot });
                }
            }
        }

        return cases;
    }

    private final boolean server;
    private final String  protocol;
    private final boolean oneSlot;

    public NetChannelTlsDrainTest(boolean server, String protocol, boolean oneSlot) {
        this.server = server;
        this.protocol = protocol;
        this.oneSlot = oneSlot;
    }

    @Test
    public void gracefulCloseDoesNotDiscardPlaintextWhileHandshakeWaitsForPeer() throws Throwable {
        long initial = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
        try (Harness h = new Harness()) {
            h.send();
            assertFalse(h.channel.findProtoContext(SslContext.class).isReady());
            assertTrue(h.channel.wContext.isEmpty(), "virtual transport has not drained");
            long blocked = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
            CloseTaskProbe.Attempt close = h.probe.start(h.channel);

            for (int i = 0; i < 100; i++) {
                assertEquals(DefaultSoTask.SoTaskStatus.Continue, close.step());
                assertEquals(0, h.closeEvents, "farewell overtook unencrypted data");
                assertFalse(close.isClosed());
                assertFalse(h.channel.isOutputClosed());
                assertTrue(h.errors.isEmpty(), h.errors.toString());
                assertEquals(blocked, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
            }
        }

        assertEquals(initial, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
    }

    @Test
    public void gracefulCloseDoesNotWaitForEmptyHandshakeTriggers() throws Throwable {
        long initial = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
        try (Harness h = new Harness()) {
            h.channel.sendData(ByteBuf.EMPTY).get();
            // The send future can complete before transport accounting releases the write.
            // Let the worker retry the close after the outstanding write drains.
            h.channel.close().get(3, TimeUnit.SECONDS);
            assertTrue(h.channel.isClose());
            assertEquals(1, h.closeEvents);
            assertTrue(h.errors.isEmpty(), h.errors.toString());
        }

        assertEquals(initial, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
    }

    @Test
    public void forceCloseReleasesPlaintextWhileHandshakeWaitsForPeer() throws Throwable {
        long initial = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
        try (Harness h = new Harness()) {
            h.send();
            h.channel.closeNow();

            assertTrue(h.channel.isClose());
            assertEquals(0, h.closeEvents);
            for (ByteBuf source : h.sources) {
                assertEquals(0, source.refCnt());
            }
        }

        assertEquals(initial, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
    }

    private final class Harness implements AutoCloseable {
        private final CloseTaskProbe  probe   = new CloseTaskProbe();
        private final List<Throwable> errors  = new ArrayList<>();
        private final List<ByteBuf>   sources = new ArrayList<>();
        private final VrtChannel      channel;
        private       int             closeEvents;

        private Harness() throws Throwable {
            VrtSoConfig transport = server ? VrtSoConfig.asServer() : VrtSoConfig.asClient();
            ProtoConfig limits = new ProtoConfig();
            ProtoConfig observer = new ProtoConfig();
            if (oneSlot) {
                transport.setSndSlotSize(1);
                // Admit all three plaintext messages while TLS is blocked on its single slot.
                observer.setSndSlotSize(3);
                limits.setSndSlotSize(1);
                limits.setRcvSlotSize(1);
            }
            try {
                this.channel = this.probe.connect(ctx -> {
                    ctx.addLast("tls", limits, new SslDuplex(SoSslUtils.sslConfig(protocol)));
                    ctx.addLastEncoder("observe", observer, new ProtoHandler<ByteBuf, ByteBuf>() {
                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                            while (src.hasMore() && dst.hasSlot()) {
                                assertTrue(dst.offerMessage(src.takeMessage()));
                            }
                            return ProtoStatus.Next;
                        }

                        @Override
                        public boolean onEvent(ProtoContext context, SoEvent event) {
                            if (event.getData() == SoCloseEvent.INSTANCE) {
                                closeEvents++;
                            }
                            return true;
                        }
                    });
                }, transport);
                this.channel.subscribe(p -> !p.isSuccess(), p -> this.errors.add(p.getError()));
            } catch (Throwable failure) {
                this.probe.close();
                throw failure;
            }
        }

        private void send() throws Exception {
            for (int i = 0; i < 3; i++) {
                ByteBuf source = ByteBufAllocator.DEFAULT.buffer(32, 32);
                source.writeBytes(new byte[32]);
                source.markWriter();
                assertEquals(32, source.readableBytes());
                this.sources.add(source);
                this.channel.sendData(source).get();
            }
        }

        @Override
        public void close() throws Exception {
            this.probe.close();
            for (ByteBuf source : this.sources) {
                assertEquals(0, source.refCnt());
            }
        }
    }
}
