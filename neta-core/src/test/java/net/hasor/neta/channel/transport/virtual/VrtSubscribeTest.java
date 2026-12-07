/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.virtual;
import java.util.ArrayList;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import net.hasor.cobble.ObjectUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.*;
import org.junit.jupiter.api.Test;

/**
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2022-11-01
 */
public class VrtSubscribeTest {
    @Test
    public void inboundWithoutSubscriberReleasesTransferredReference() throws Throwable {
        verifyUnobservedInbound(false);
    }

    @Test
    public void filteredInboundReleasesTransferredReference() throws Throwable {
        verifyUnobservedInbound(true);
    }

    @Test
    public void throwingSelectorReleasesUndeliveredInput() throws Throwable {
        verifyTransfer(false, channel -> channel.subscribe(payload -> {
            throw new IllegalStateException("selector failure");
        }, SubscribeMode.SYNC, payload -> org.junit.jupiter.api.Assertions.fail("not selected")));
    }

    @Test
    public void unsubscribedListenerDoesNotKeepInput() throws Throwable {
        verifyTransfer(false, channel -> channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, payload -> org.junit.jupiter.api.Assertions.fail("unsubscribed")).unSubscribe());
    }

    @Test
    public void virtualSendWithoutSubscriberRetainsSendRequestOwnership() throws Throwable {
        verifyTransfer(true, channel -> {
        });
    }

    @Test
    public void filteredVirtualSendRetainsSendRequestOwnership() throws Throwable {
        verifyTransfer(true, channel -> channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, payload -> org.junit.jupiter.api.Assertions.fail("wrong direction")));
    }

    @Test
    public void throwingCallbackKeepsDeliveredOwnership() throws Throwable {
        verifyTransfer(false, channel -> channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, payload -> {
            ((ByteBuf) payload.getData()).release();
            throw new IllegalStateException("callback failure after consuming input");
        }));
    }

    @Test
    public void laterSelectorFailureDoesNotReleaseDeliveredInput() throws Throwable {
        verifyTransfer(false, channel -> {
            channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, payload -> ((ByteBuf) payload.getData()).release());
            channel.subscribe(payload -> {
                throw new IllegalStateException("later selector failure");
            }, SubscribeMode.SYNC, payload -> org.junit.jupiter.api.Assertions.fail("not selected"));
        });
    }

    @Test
    public void callbackCanCloseChannelAndReleaseInput() throws Throwable {
        verifyTransfer(false, channel -> channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, payload -> {
            channel.closeNow();
            ((ByteBuf) payload.getData()).release();
            throw new IllegalStateException("callback failure after close");
        }));
    }

    @Test
    public void selectorCanUnsubscribeAndCloseWithoutAcceptingInput() throws Throwable {
        verifyTransfer(false, channel -> {
            SubscribeHolder[] holder = new SubscribeHolder[1];
            holder[0] = channel.subscribe(payload -> {
                holder[0].unSubscribe();
                channel.closeNow();
                return false;
            }, SubscribeMode.SYNC, payload -> org.junit.jupiter.api.Assertions.fail("not selected"));
        });
    }

    @Test
    public void unobservedObjectsUseGenericReleaseConventions() throws Throwable {
        NetManager manager = new NetManager();
        AtomicInteger released = new AtomicInteger();
        AtomicInteger closed = new AtomicInteger();

        try {
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), ProtoHelper.standard().build(), VrtSoConfig.asDefault());
            channel.receiveData((net.hasor.cobble.function.Release) released::incrementAndGet);
            channel.receiveData((java.io.Closeable) closed::incrementAndGet);
            channel.closeNow();

            org.junit.jupiter.api.Assertions.assertEquals(1, released.get());
            org.junit.jupiter.api.Assertions.assertEquals(1, closed.get());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    public void asyncCallbackKeepsExistingRetainedLifetime() throws Throwable {
        NetManager manager = new NetManager();
        ByteBuf input = ByteBufAllocator.DEFAULT.buffer(3);
        input.writeBytes(new byte[] { 1, 2, 3 });
        input.markWriter();
        CompletableFuture<Void> drained = new CompletableFuture<>();
        try {
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), ProtoHelper.standard().build(), VrtSoConfig.asDefault());
            channel.subscribe(PlayLoad::isInbound, SubscribeMode.ASYNC, payload -> {
                if (payload.getData() instanceof ByteBuf) {
                    ((ByteBuf) payload.getData()).release();
                } else {
                    drained.complete(null);
                }
            });

            input.retain();
            channel.receiveData(input);
            // The same subscription drains sequentially, including the first callback's finally block.
            channel.receiveData("barrier");
            drained.get(5, TimeUnit.SECONDS);
            channel.closeNow();

            org.junit.jupiter.api.Assertions.assertEquals(1, input.refCnt());
            org.junit.jupiter.api.Assertions.assertArrayEquals(new byte[] { 1, 2, 3 }, input.asByteArray());
        } finally {
            try {
                manager.shutdown();
            } finally {
                input.release();
            }
        }
    }

    private void verifyTransfer(boolean outbound, Consumer<VrtChannel> subscriptions) throws Throwable {
        NetManager manager = new NetManager();
        ByteBuf input = ByteBufAllocator.DEFAULT.buffer(3);
        input.writeBytes(new byte[] { 1, 2, 3 });
        input.markWriter();
        try {
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), ProtoHelper.standard().build(), VrtSoConfig.asDefault());
            subscriptions.accept(channel);

            input.retain();
            if (outbound) {
                channel.sendData(input).get(5, TimeUnit.SECONDS);
            } else {
                channel.receiveData(input);
            }
            channel.closeNow();

            org.junit.jupiter.api.Assertions.assertEquals(1, input.refCnt(), "only the explicitly retained test reference survives");
            org.junit.jupiter.api.Assertions.assertArrayEquals(new byte[] { 1, 2, 3 }, input.asByteArray());
        } finally {
            try {
                manager.shutdown();
            } finally {
                input.release();
            }
        }
    }

    private void verifyUnobservedInbound(boolean filtered) throws Throwable {
        NetManager manager = new NetManager();
        ByteBuf input = ByteBufAllocator.DEFAULT.buffer(3);
        input.writeBytes(new byte[] { 1, 2, 3 });
        input.markWriter();
        AtomicInteger callbacks = new AtomicInteger();
        try {
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), ProtoHelper.standard().build(), VrtSoConfig.asDefault());
            if (filtered) {
                channel.subscribe(PlayLoad::isOutbound, SubscribeMode.SYNC, payload -> callbacks.incrementAndGet());
            }

            input.retain();
            channel.receiveData(input);
            channel.closeNow();

            org.junit.jupiter.api.Assertions.assertEquals(0, callbacks.get());
            org.junit.jupiter.api.Assertions.assertEquals(1, input.refCnt(), "unobserved input must release only the transferred reference");
            org.junit.jupiter.api.Assertions.assertArrayEquals(new byte[] { 1, 2, 3 }, input.asByteArray());
        } finally {
            try {
                manager.shutdown();
            } finally {
                input.release();
            }
        }
    }

    @Test
    public void direct() throws Throwable {
        ProtoInitializer initializer = ProtoHelper.standard().build();

        NetManager neta = new NetManager();
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());

        ArrayList<Object> event = new ArrayList<>();
        channel.subscribe(PlayLoad::isOutbound, SubscribeMode.SYNC, data -> {
            event.add(data.getData());
        });

        channel.sendData("Hello Vrt");
        assert ObjectUtils.equals(event.get(0), "Hello Vrt");

        neta.shutdown();
    }

    @Test
    public void convert() throws Throwable {
        ProtoInitializer initializer = ProtoHelper.object().nextEncoder((context, src, dst) -> {
            dst.offerMessage("Data: " + src.takeMessage());
            return ProtoStatus.Next;
        }).build();

        NetManager neta = new NetManager();
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());

        ArrayList<Object> event = new ArrayList<>();
        channel.subscribe(PlayLoad::isOutbound, SubscribeMode.SYNC, data -> {
            event.add(data.getData());
        });

        channel.sendData("Hello Vrt");
        assert ObjectUtils.equals(event.get(0), "Data: Hello Vrt");

        neta.shutdown();
    }
}
