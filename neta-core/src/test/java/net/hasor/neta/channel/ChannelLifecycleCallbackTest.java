/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;

public class ChannelLifecycleCallbackTest extends AbstractStackTest {
    @Test
    public void lifecycleCallbacks_initActiveClose() throws Throwable {
        List<String> lifecycle = Collections.synchronizedList(new ArrayList<>());

        ProtoHandler<Integer, Integer> handler = new ProtoHandler<Integer, Integer>() {
            @Override
            public void onInit(String name, int poolSize, ProtoContext context) {
                lifecycle.add("init");
            }

            @Override
            public void onActive(ProtoContext context) {
                lifecycle.add("active");
            }

            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) {
                lifecycle.add("message");
                dst.offerMessage(src.takeMessage(src.queueSize()));
                return ProtoStatus.Next;
            }

            @Override
            public void onClose(ProtoContext context) {
                lifecycle.add("close");
            }
        };

        ProtoInitializer initializer = ProtoHelper.typed(Integer.class, Integer.class)  //
                .nextDecoder("L1", handler)                                              //
                .build();

        NetManager neta = new NetManager();
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, VrtSoConfig.asServer());

        // after connect, init and active should have been called
        assert lifecycle.contains("init");
        assert lifecycle.contains("active");
        assert !lifecycle.contains("close");

        channel.receiveData(1);
        Thread.sleep(100);
        assert lifecycle.contains("message");

        channel.closeNow();
        Thread.sleep(100);
        assert lifecycle.contains("close");

        neta.shutdown();
    }

    @Test
    public void onCloseListener_notified() throws Throwable {
        ProtoInitializer initializer = ProtoHelper.typed(Integer.class, Integer.class)  //
                .nextDecoder("L1", doNextHandler("a", new ArrayList<>(), new ArrayList<>()))//
                .build();

        NetManager neta = new NetManager();
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, VrtSoConfig.asServer());

        CountDownLatch closeLatch = new CountDownLatch(1);
        AtomicBoolean closeCalled = new AtomicBoolean(false);
        channel.onClose(ch -> {
            closeCalled.set(true);
            closeLatch.countDown();
        });

        assert !channel.isClose();
        channel.closeNow();

        boolean awaited = closeLatch.await(2, TimeUnit.SECONDS);
        assert awaited;
        assert closeCalled.get();
        assert channel.isClose();

        neta.shutdown();
    }

    @Test
    public void virtualGracefulCloseCompletesLifecycleAsync() throws Throwable {
        AtomicBoolean lifecycleClosed = new AtomicBoolean();
        ProtoInitializer initializer = ProtoHelper.typed(Integer.class, Integer.class)//
                .nextDecoder("L1", new ProtoHandler<Integer, Integer>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) {
                        return ProtoStatus.Next;
                    }

                    @Override
                    public void onClose(ProtoContext context) {
                        lifecycleClosed.set(true);
                    }
                })//
                .build();

        NetManager neta = new NetManager();
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, VrtSoConfig.asServer());
        Future<NetChannel> closeFuture = channel.close();

        // Graceful close runs on the pipeline executor for all transports (uniform close path).
        closeFuture.get();

        assert closeFuture.isDone();
        assert channel.isClose();
        assert lifecycleClosed.get();
        assert neta.getContext().findChannel(channel.getChannelId()) == null;

        neta.shutdown();
    }
}
