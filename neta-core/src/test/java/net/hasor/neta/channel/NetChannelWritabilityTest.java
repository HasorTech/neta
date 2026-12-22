/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class NetChannelWritabilityTest {
    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void ioThreadDetectionDoesNotDependOnFactoryNames() throws Exception {
        NetConfig config = new NetConfig();
        config.setThreadFactory((loader, template) -> task -> new Thread(task, "custom-business-looking-name"));
        NetManager manager = new NetManager(config);
        try {
            assertFalse(NetChannel.isCurrentThreadInIoThread());
            SoContextService service = (SoContextService) manager.getContext();
            assertTrue(service.getIoExecutor().submit(NetChannel::isCurrentThreadInIoThread).get(3, TimeUnit.SECONDS));
            assertFalse(NetChannel.isCurrentThreadInIoThread());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void gracefulCloseClosesAdmissionBeforeDraining() throws Exception {
        verifyClose(0);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void forcedCloseClosesAdmissionBeforeInFlightOwnerExits() throws Exception {
        verifyClose(1);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void transportCloseClosesAdmissionBeforeInFlightOwnerExits() throws Exception {
        verifyClose(2);
    }

    private void verifyClose(int mode) throws Exception {
        NetManager manager = new NetManager();
        SoSndData active = null;

        try {
            NetChannel channel = manager.connectSync(new VrtSocketAddress(1), ctx -> {
            }, VrtSoConfig.asServer());
            assertSame(channel, channel.whenWritable().getResult());
            active = WriteRetryTestHelper.onWorker(channel, () -> {
                synchronized (channel) {
                    channel.sendData(ByteBuf.wrap(new byte[] { 1 }));
                    return channel.wContext.popData();
                }
            });

            assertNotNull(active);
            assertEquals(1, channel.getPendingSendBytes());
            assertTrue(channel.isWritable());
            if (mode == 0) {
                channel.close();
            } else if (mode == 1) {
                channel.closeNow();
            } else {
                ((SoContextService) manager.getContext()).doCloseChannel(channel, "test transport closure", null);
            }

            assertInstanceOf(SoCloseException.class, channel.whenWritable().getCause());
            assertEquals(1, channel.getPendingSendBytes());
            assertFalse(channel.isWritable());

            active.failed(new SoCloseException("in-flight owner exits"));
            active = null;
            channel.closeFuture.get(3, TimeUnit.SECONDS);

            assertEquals(0, channel.getPendingSendBytes());
            assertFalse(channel.isWritable());
        } finally {
            if (active != null) {
                active.failed(new SoCloseException("test cleanup"));
            }
            manager.shutdown();
        }
    }
}
