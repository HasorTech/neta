/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

/**
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2022-11-01
 */
public class ProtoEventTest extends AbstractStackTest {
    private static ProtoDuplex<Integer, Integer, Integer, Integer> theDuplexer(String tag, List<String> record) {
        return new ProtoDuplex<Integer, Integer, Integer, Integer>() {
            @Override
            public void onInit(String name, int rcvSize, int sndSize, ProtoContext context) {
                record.add(tag + "-OnInit");
            }

            @Override
            public void onActive(ProtoContext context) {
                record.add(tag + "-OnActive");
            }

            @Override
            public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) {
                record.add(tag + "-OnEvent-" + (isRcv ? "rcv" : "snd"));
                return true;
            }

            @Override
            public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<Integer> rcvUp, ProtoSndQueue<Integer> rcvDown, ProtoRcvQueue<Integer> sndUp, ProtoSndQueue<Integer> sndDown) {
                if (isRcv) {
                    record.add(tag + "-OnMessage-rcv");
                    rcvDown.offerMessage(rcvUp.takeMessage(rcvUp.queueSize()));
                } else {
                    record.add(tag + "-OnMessage-snd");
                    sndDown.offerMessage(sndUp.takeMessage(sndUp.queueSize()));
                }
                return ProtoStatus.Next;
            }

            @Override
            public ProtoStatus onError(ProtoContext context, boolean isRcv, Throwable e, ProtoExceptionHolder eh) {
                record.add(tag + "-OnError-" + (isRcv ? "rcv" : "snd"));
                return ProtoStatus.Next;
            }

            @Override
            public void onClose(ProtoContext context) {
            }
        };
    }

    private static ProtoHandler<Integer, Integer> theHandler(String tag, List<String> record) {
        return new ProtoHandler<Integer, Integer>() {
            @Override
            public void onInit(String name, int poolSize, ProtoContext context) {
                record.add(tag + "-OnInit");
            }

            @Override
            public void onActive(ProtoContext context) {
                record.add(tag + "-OnActive");
            }

            @Override
            public boolean onEvent(ProtoContext context, SoEvent event) {
                record.add(tag + "-OnEvent");
                return true;
            }

            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) {
                record.add(tag + "-OnMessage");
                dst.offerMessage(src.takeMessage(src.queueSize()));
                return ProtoStatus.Next;
            }

            @Override
            public ProtoStatus onError(ProtoContext context, Throwable e, ProtoExceptionHolder eh) {
                record.add(tag + "-OnError");
                return ProtoStatus.Next;
            }
        };
    }

    @Test
    public void subscriptionsObserveTheEventAfterThePipeline() throws Throwable {
        List<String> calls = new ArrayList<>();
        try (NetManager neta = new NetManager()) {
            neta.subscribe(payload -> true, payload -> calls.add("message"));
            var typed = neta.subscribeEvent(payload -> payload.getEvent().getEventType() == String.class, payload -> calls.add((String) payload.getEvent().getData()));
            neta.subscribeEvent(payload -> payload.getEvent().getEventType() == String.class, payload -> {
                SoEvent event = payload.getEvent();
                assertTrue(payload.isEvent());
                assertNull(payload.getData());
                assertSame(payload.getSource(), event.getSource());
                assertTrue(payload.isSuccess());
                assertFalse(payload.isInbound());
                assertFalse(payload.isOutbound());
                assertSame(String.class, event.getEventType());
                calls.add("all");
            });
            VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), ctx -> ctx.addLastDecoder(theHandler("decoder", calls)), VrtSoConfig.asServer());
            calls.clear();

            channel.fireEvent(String.class, "typed");
            channel.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            typed.unSubscribe();
            channel.fireEvent(String.class, "ignored by typed subscription");
            channel.whenEventsDelivered().get(3, TimeUnit.SECONDS);

            assertEquals(List.of("decoder-OnEvent", "typed", "all", "decoder-OnEvent", "all"), calls);
        }
    }

    @Test
    public void eventClassificationUsesThePublicationKind() {
        SoEvent event = SoEventObject.of(null, String.class, "signal");
        PlayLoad eventNotification = PlayLoadObject.ofEvent(event);
        PlayLoad message = PlayLoadObject.of(null, event, true, false);
        PlayLoad failure = PlayLoadObject.ofError(null, new IllegalStateException(), true, false);

        assertTrue(eventNotification.isEvent());
        assertSame(event, eventNotification.getEvent());
        assertNull(eventNotification.getData());
        assertFalse(message.isEvent());
        assertNull(message.getEvent());
        assertSame(event, message.getData());
        assertFalse(failure.isEvent());
        assertNull(failure.getEvent());
    }

    @Test
    public void defaultEventSubscriptionDeliversInOrder() throws Throwable {
        var events = new LinkedBlockingQueue<Integer>();
        try (NetManager neta = new NetManager()) {
            var subscription = neta.subscribeEvent(payload -> payload.getEvent().getEventType() == Integer.class, payload -> events.add((Integer) payload.getEvent().getData()));
            assertNotNull(subscription);
            VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), ctx -> {
            }, VrtSoConfig.asServer());

            channel.fireEvent(Integer.class, 1);
            channel.fireEvent(String.class, "other type");
            channel.fireEvent(Integer.class, 2);
            assertEquals(1, events.poll(3, TimeUnit.SECONDS));
            assertEquals(2, events.poll(3, TimeUnit.SECONDS));
            subscription.unSubscribe();
            channel.fireEvent(Integer.class, 3);
            assertTrue(events.isEmpty());
        }
    }

    @Test
    public void channelScopedSubscriptionsExcludeEventsFromOtherChannels() throws Throwable {
        List<Object> all = new ArrayList<>();
        List<String> typed = new ArrayList<>();
        List<SoChannel<?>> selected = new ArrayList<>();
        try (NetManager neta = new NetManager()) {
            ProtoInitializer initializer = ctx -> {
            };
            var channel = neta.connectSync(new VrtSocketAddress(1), initializer, VrtSoConfig.asServer());
            var other = neta.connectSync(new VrtSocketAddress(2), initializer, VrtSoConfig.asServer());

            neta.subscribeEvent(channel.getChannelId(), payload -> all.add(payload.getEvent().getData()));
            neta.getContext().subscribeEvent(payload -> payload.getSource().getChannelId() == channel.getChannelId() && payload.getEvent().getEventType() == String.class, payload -> typed.add((String) payload.getEvent().getData()));

            channel.subscribeEvent(payload -> payload.getEvent().getEventType() == String.class, payload -> selected.add(payload.getSource()));

            other.fireEvent(String.class, "other channel");
            channel.fireEvent(Integer.class, 1);
            channel.fireEvent(String.class, "selected channel");
            channel.whenEventsDelivered().get(3, TimeUnit.SECONDS);

            assertEquals(List.of(1, "selected channel"), all);
            assertEquals(List.of("selected channel"), typed);
            assertEquals(List.of(channel), selected);
        }
    }

    @Test
    public void asyncEventRetainsThePayloadUntilDelivery() throws Throwable {
        ByteBuf payload = ByteBuf.wrap(new byte[] { 7 });
        var events = new LinkedBlockingQueue<Byte>();
        try (NetManager neta = new NetManager()) {
            neta.subscribeEvent(notification -> notification.getEvent().getEventType() == ByteBuf.class, message -> {
                ByteBuf event = (ByteBuf) message.getEvent().getData();
                events.add(event.getByte(event.readerIndex()));
            });
            VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), ctx -> {
            }, VrtSoConfig.asServer());

            try {
                channel.fireEvent(ByteBuf.class, payload);
            } finally {
                payload.release();
            }
            assertEquals((byte) 7, events.poll(3, TimeUnit.SECONDS));
        }
        assertEquals(0, payload.refCnt());
    }

    @Test
    public void eventTest_0() throws Throwable {
        List<String> record = new ArrayList<>();

        ProtoInitializer initializer = (ctx) -> {
            ctx.addLastDecoder(theHandler("dec1", record));
            ctx.addLastDecoder(theHandler("dec2", record));

            ctx.addLastEncoder(theHandler("enc1", record));
            ctx.addLastEncoder(theHandler("enc2", record));
        };

        NetManager neta = new NetManager();
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, VrtSoConfig.asServer());

        channel.fireEvent(ProtoEventTest.class, this);

        assert record.size() == 10;
        assert StringUtils.equals(record.get(0), "dec1-OnInit");
        assert StringUtils.equals(record.get(1), "dec2-OnInit");
        assert StringUtils.equals(record.get(2), "enc1-OnInit");
        assert StringUtils.equals(record.get(3), "enc2-OnInit");
        assert StringUtils.equals(record.get(4), "dec1-OnActive");
        assert StringUtils.equals(record.get(5), "dec2-OnActive");
        assert StringUtils.equals(record.get(6), "enc1-OnActive");
        assert StringUtils.equals(record.get(7), "enc2-OnActive");
        //
        assert StringUtils.equals(record.get(8), "dec1-OnEvent");
        assert StringUtils.equals(record.get(9), "dec2-OnEvent");
        neta.shutdown();
    }

    @Test
    public void eventTest_0_sndOnly() throws Throwable {
        List<String> record = new ArrayList<>();

        ProtoInitializer initializer = (ctx) -> {
            ctx.addLastDecoder(theHandler("dec1", record));
            ctx.addLastDecoder(theHandler("dec2", record));

            ctx.addLastEncoder(theHandler("enc1", record));
            ctx.addLastEncoder(theHandler("enc2", record));
        };

        NetManager neta = new NetManager();
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, VrtSoConfig.asServer());
        channel.notifyEvent(false, null, ProtoEventTest.class, this);

        assert record.size() == 10;
        assert StringUtils.equals(record.get(8), "enc2-OnEvent");
        assert StringUtils.equals(record.get(9), "enc1-OnEvent");
        neta.shutdown();
    }

    @Test
    public void eventTest_1() throws Throwable {
        List<String> record = new ArrayList<>();

        ProtoInitializer initializer = (ctx) -> {
            ctx.addLastDecoder(theHandler("dec1", record));
            ctx.addLastDecoder(theHandler("dec2", record));

            ctx.addLastDecoder("s1", (context, src, dst) -> {
                context.fireEvent(ProtoEventTest.class, this);
                return ProtoStatus.Next;
            });

            ctx.addLastEncoder(theHandler("enc1", record));
            ctx.addLastEncoder(theHandler("enc2", record));
        };

        NetManager neta = new NetManager();
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, VrtSoConfig.asServer());

        channel.receiveData(1);

        // s1 fires fireEvent from within RCV — event travels RCV direction only (toward enc1/enc2
        // wrappers, which are transparent in RCV mode). Encoders receive no Event.
        // After all decoders complete, doSndLife runs enc2→enc1.
        assert record.size() == 12;
        assert StringUtils.equals(record.get(8), "dec1-OnMessage");
        assert StringUtils.equals(record.get(9), "dec2-OnMessage");
        assert StringUtils.equals(record.get(10), "enc2-OnMessage");    // doSndLife after last decoder
        assert StringUtils.equals(record.get(11), "enc1-OnMessage");
        neta.shutdown();
    }

    @Test
    public void eventTest_2_nestedRcvOnlyForward() throws Throwable {
        List<String> record = new ArrayList<>();

        ProtoInitializer initializer = (ctx) -> {
            ctx.addLastDecoder(theHandler("dec1", record));
            ctx.addLastDecoder("mid", (context, src, dst) -> {
                record.add("mid-OnMessage");
                context.fireEvent(ProtoEventTest.class, this);
                dst.offerMessage(src.takeMessage(src.queueSize()));
                return ProtoStatus.Next;
            });
            ctx.addLastDecoder(theHandler("dec2", record));
        };

        NetManager neta = new NetManager();
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, VrtSoConfig.asServer());

        channel.receiveData(1);

        assert record.contains("dec1-OnMessage");
        assert record.contains("mid-OnMessage");
        assert record.contains("dec2-OnEvent");
        assert record.stream().filter(value -> StringUtils.equals("dec2-OnEvent", value)).count() == 1;
        assert !record.contains("dec1-OnEvent");
        assert !record.contains("mid-OnEvent");
        neta.shutdown();
    }

    @Test
    public void eventTest_3_reverseFromRcvUsesSndDirection() throws Throwable {
        List<String> record = new ArrayList<>();

        ProtoInitializer initializer = (ctx) -> {
            ctx.addLast("a", theDuplexer("a", record));
            ctx.addLast("mid", new ProtoDuplex<Integer, Integer, Integer, Integer>() {
                @Override
                public void onInit(String name, int rcvSize, int sndSize, ProtoContext context) {
                }

                @Override
                public void onActive(ProtoContext context) {
                }

                @Override
                public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) {
                    record.add("mid-OnEvent-" + (isRcv ? "rcv" : "snd"));
                    return true;
                }

                @Override
                public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<Integer> rcvUp, ProtoSndQueue<Integer> rcvDown, ProtoRcvQueue<Integer> sndUp, ProtoSndQueue<Integer> sndDown) throws Throwable {
                    if (isRcv) {
                        context.fireEventReverse(String.class, "upstream");
                        rcvDown.offerMessage(rcvUp.takeMessage(rcvUp.queueSize()));
                    } else {
                        sndDown.offerMessage(sndUp.takeMessage(sndUp.queueSize()));
                    }
                    return ProtoStatus.Next;
                }

                @Override
                public ProtoStatus onError(ProtoContext context, boolean isRcv, Throwable e, ProtoExceptionHolder eh) {
                    return ProtoStatus.Next;
                }

                @Override
                public void onClose(ProtoContext context) {
                }
            });
            ctx.addLast("c", theDuplexer("c", record));
        };

        NetManager neta = new NetManager();
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, VrtSoConfig.asServer());

        channel.receiveData(1);

        assert record.contains("a-OnEvent-snd");
        assert !record.contains("c-OnEvent-rcv");
        assert !record.contains("mid-OnEvent-rcv");
        neta.shutdown();
    }

    @Test
    public void eventTest_4_explicitRcvFromSndUsesForwardDirection() throws Throwable {
        List<String> record = new ArrayList<>();

        ProtoInitializer initializer = (ctx) -> {
            ctx.addLast("a", theDuplexer("a", record));
            ctx.addLast("mid", new ProtoDuplex<Integer, Integer, Integer, Integer>() {
                @Override
                public void onInit(String name, int rcvSize, int sndSize, ProtoContext context) {
                }

                @Override
                public void onActive(ProtoContext context) {
                }

                @Override
                public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) {
                    record.add("mid-OnEvent-" + (isRcv ? "rcv" : "snd"));
                    return true;
                }

                @Override
                public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<Integer> rcvUp, ProtoSndQueue<Integer> rcvDown, ProtoRcvQueue<Integer> sndUp, ProtoSndQueue<Integer> sndDown) throws Throwable {
                    if (isRcv) {
                        rcvDown.offerMessage(rcvUp.takeMessage(rcvUp.queueSize()));
                    } else {
                        context.fireEventRcv(String.class, "force-rcv");
                        sndDown.offerMessage(sndUp.takeMessage(sndUp.queueSize()));
                    }
                    return ProtoStatus.Next;
                }

                @Override
                public ProtoStatus onError(ProtoContext context, boolean isRcv, Throwable e, ProtoExceptionHolder eh) {
                    return ProtoStatus.Next;
                }

                @Override
                public void onClose(ProtoContext context) {
                }
            });
            ctx.addLast("c", theDuplexer("c", record));
        };

        NetManager neta = new NetManager();
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, VrtSoConfig.asServer());

        channel.sendData(1).get();

        assert record.contains("c-OnEvent-rcv");
        assert !record.contains("a-OnEvent-snd");
        assert !record.contains("mid-OnEvent-snd");
        neta.shutdown();
    }
}
