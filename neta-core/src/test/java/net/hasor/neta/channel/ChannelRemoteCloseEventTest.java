/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;

public class ChannelRemoteCloseEventTest {
    @Test
    public void beforeCloseEvent_remoteClose_isNotFired() throws Throwable {
        AtomicBoolean eventReceived = new AtomicBoolean(false);
        CountDownLatch closeLatch = new CountDownLatch(1);

        ProtoHandler<Integer, Integer> handler = new ProtoHandler<Integer, Integer>() {
            @Override
            public boolean onEvent(ProtoContext context, SoEvent event) {
                if (event.getData() == SoCloseEvent.INSTANCE) {
                    eventReceived.set(true);
                }
                return true;
            }

            @Override
            public void onClose(ProtoContext context) {
                closeLatch.countDown();
            }

            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) {
                dst.offerMessage(src.takeMessage(src.queueSize()));
                return ProtoStatus.Next;
            }
        };

        ProtoInitializer initializer = ProtoHelper.typed(Integer.class, Integer.class).nextDecoder("handler", handler).build();

        NetManager neta = new NetManager();
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, VrtSoConfig.asServer());

        channel.receiveData(1);
        Thread.sleep(30);

        channel.soContext.notifyChannelClose(channel.getChannelId(), true);

        boolean closed = closeLatch.await(2, TimeUnit.SECONDS);
        assert closed : "onClose must be called after remote close";
        assert !eventReceived.get() : "SoBeforeCloseEvent must NOT be fired on remote close";

        neta.shutdown();
    }

    // -------------------------------------------------------------------------
    // Multi-handler chain: each handler observes the same lifecycle ordering
    // -------------------------------------------------------------------------

    /**
     * Verifies lifecycle order: onActive → onMessage → onClose.
     */
}
