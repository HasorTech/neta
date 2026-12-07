/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Timeout;

public class NetChannelCloseObserverTest {
    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closeExceptionsDoNotInterruptClosingOtherConnections() throws Throwable {
        verify(false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closeErrorsDoNotInterruptClosingOtherConnections() throws Throwable {
        verify(true);
    }

    private void verify(boolean error) throws Throwable {
        NetManager manager = new NetManager();
        AtomicInteger notified = new AtomicInteger();
        AtomicBoolean throwing = new AtomicBoolean(true);
        List<NetChannel> channels = new ArrayList<>();
        List<ByteBuf> input = new ArrayList<>();

        try {
            for (int i = 0; i < 16; i++) {
                VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), ctx ->
                        ctx.addLastDecoder("held-input", (context, src, dst) -> ProtoStatus.Stop), VrtSoConfig.asServer());
                channels.add(channel);
                ByteBuf buffer = ByteBuf.wrap(new byte[] { (byte) i });
                input.add(buffer);
                channel.receiveData(buffer);
                channel.onClose(closed -> {
                    notified.incrementAndGet();
                    if (!throwing.get()) {
                        return;
                    }
                    if (error) {
                        throw new AssertionError("close observer error");
                    }

                    throw new IllegalStateException("close observer exception");
                });
            }
            ((SoContextService) manager.getContext()).closeAll(true);
            assertEquals(channels.size(), notified.get());
            for (NetChannel channel : channels) {
                assertTrue(channel.closeFuture.isDone());
                assertNull(manager.getContext().findChannel(channel.getChannelId()));
            }
            for (ByteBuf buffer : input) assertTrue(buffer.isFree());
        } finally {
            throwing.set(false);
            manager.shutdown();
        }
    }
}
