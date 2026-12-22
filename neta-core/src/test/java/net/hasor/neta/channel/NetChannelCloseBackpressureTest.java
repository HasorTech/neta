/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class NetChannelCloseBackpressureTest {
    @Test
    public void repeatedCloseFlushDoesNotExpandBlockedTransportBacklog() throws Throwable {
        verifyBlockedClose(false);
    }

    @Test
    public void forceCloseReleasesBothBlockedQueues() throws Throwable {
        verifyBlockedClose(true);
    }

    private void verifyBlockedClose(boolean force) throws Throwable {
        long allocations = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
        byte[] expected = new byte[1024];

        for (int i = 0; i < expected.length; i++) {
            expected[i] = (byte) i;
        }
        ByteBuf source = ByteBuf.wrap(expected);
        ByteBuf prefix = ByteBuf.wrap(new byte[] { 1, 2, 3 });
        Encoder encoder = new Encoder();
        ByteArrayOutputStream received = new ByteArrayOutputStream();

        try (CloseTaskProbe probe = new CloseTaskProbe()) {
            VrtSoConfig transport = VrtSoConfig.asServer();
            transport.setSndSlotSize(1);
            NetChannel channel = probe.connect(ctx -> ctx.addLastEncoder("encode", encoder), transport);
            channel.subscribe(p -> p.isOutbound() && p.isSuccess(), p -> {
                if (p.getData() instanceof ByteBuf data) {
                    received.writeBytes(data.asByteArray());
                }
            });
            CloseTaskProbe.Attempt closing;
            Future<?> sending;
            synchronized (channel) {
                // The real transport defers submission while the pipeline monitor is held.
                channel.sendEncoded(new Object[] { prefix });
                sending = channel.sendData(source);

                assertFalse(channel.wContext.isEmpty());
                assertTrue(source.readableBytes() > 0);
                int encoded = encoder.output.size();
                long blocked = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
                encoder.open = true;
                closing = probe.start(channel);
                for (int i = 0; i < 100; i++) {
                    assertEquals(DefaultSoTask.SoTaskStatus.Continue, closing.step());
                    assertFalse(closing.isClosed());
                    assertEquals(encoded, encoder.output.size(), "close expanded a blocked transport queue");
                    assertEquals(blocked, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
                    assertEquals(0, encoder.closeEvents);
                }
                if (force) {
                    channel.closeNow();
                }
            }
            if (force) {
                channel.whenEventsDelivered().get(3, TimeUnit.SECONDS);
                assertEquals(0, received.size());
            } else {
                channel.flushPendingIo();
                // The send worker can acquire the channel only after we leave the synchronized block.
                sending.get(3, TimeUnit.SECONDS);
                for (int i = 0; i < 1000 && !closing.isClosed(); i++) {
                    closing.step();
                }

                assertTrue(closing.isClosed());
                assertEquals(1, encoder.closeEvents);
                channel.whenEventsDelivered().get(3, TimeUnit.SECONDS);

                ByteArrayOutputStream wire = new ByteArrayOutputStream();
                wire.writeBytes(new byte[] { 1, 2, 3 });
                wire.writeBytes(expected);
                assertArrayEquals(wire.toByteArray(), received.toByteArray());
            }

            assertEquals(0, prefix.refCnt());
            assertEquals(0, source.refCnt());
            for (ByteBuf data : encoder.output) {
                assertEquals(0, data.refCnt());
            }
        } finally {
            if (source.refCnt() > 0) {
                source.release();
            }
        }

        assertEquals(allocations, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
    }

    private static final class Encoder implements ProtoHandler<ByteBuf, ByteBuf> {
        private final List<ByteBuf> output = new ArrayList<>();
        private       int           closeEvents;
        private       boolean       open;

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
            if (this.open && src.hasMore() && dst.hasSlot()) {
                ByteBuf source = src.peekMessage();
                int length = Math.min(8, source.readableBytes());
                ByteBuf next = ByteBufAllocator.DEFAULT.buffer(length, length);
                source.readBuffer(next, length);
                source.markReader();
                next.markWriter();
                this.output.add(next);
                assertTrue(dst.offerMessage(next));
                if (source.readableBytes() == 0) {
                    src.skipMessage(1);
                }
            }
            return ProtoStatus.Next;
        }

        @Override
        public boolean onEvent(ProtoContext context, SoEvent event) {
            if (event.getData() == SoCloseEvent.INSTANCE) {
                this.closeEvents++;
            }
            return true;
        }
    }
}
