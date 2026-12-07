/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.ssl;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Queue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.ThreadUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtListen;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;

public class SslRoutingLifecycleTest extends SslRoutingTestSupport {
    @Test
    public void tagHandlerReleasesOnlyItsInputReference() throws Throwable {
        this.autoCloseNeta(neta -> {
            VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), ctx -> ctx.addLast("tag", createTagHandler("http/1.1", new ArrayList<>())), VrtSoConfig.asDefault());
            Queue<ByteBuf> received = new ArrayDeque<>();
            channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, payload -> received.add((ByteBuf) payload.getData()));
            ByteBuf input = net.hasor.neta.bytebuf.ByteBufAllocator.DEFAULT.buffer(3);
            input.writeBytes(new byte[] { 'a', 'b', 'c' });
            input.markWriter();
            input.retain();
            try {
                channel.receiveData(input);
                org.junit.jupiter.api.Assertions.assertEquals(1, input.refCnt(), "the handler owns one reference, the application owns the other");
                org.junit.jupiter.api.Assertions.assertEquals(1, received.size());
                ByteBuf output = received.remove();
                try {
                    org.junit.jupiter.api.Assertions.assertEquals("[http/1.1]abc", output.getString(0, output.readableBytes(), java.nio.charset.StandardCharsets.US_ASCII));
                } finally {
                    output.release();
                }
            } finally {
                input.release();
                ByteBuf output;
                while ((output = received.poll()) != null)
                    output.release();
                channel.closeNow();
            }
        });
    }

    @Test
    public void routing_sslEvent_propagation() throws Throwable {
        this.autoCloseNeta(neta -> {
            AtomicReference<SslHandshakeEvent> capturedEvent = new AtomicReference<>();
            CountDownLatch eventLatch = new CountDownLatch(1);

            SslConfig sslConf = sslConfig();
            sslConf.setAppProtocol(new String[] { "http/2", "http/1.1" });
            sslConf.setAppProtocolSelector((channel, protocols) -> "http/2");

            // Server stack: SSL → String, with network event listener
            ProtoInitializer serverStack = ctx -> {
                ctx.addLast("SSL", new SslDuplex(sslConf));
                // String codec with SslEvent listener
                ctx.addLast("string", new ProtoDuplex<ByteBuf, String, String, ByteBuf>() {
                    @Override
                    public void onInit(String name, int rcvSize, int sndSize, ProtoContext context) {
                    }

                    @Override
                    public void onActive(ProtoContext context) {
                    }

                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) {
                        if (event.getEventType() == SslHandshakeEvent.class && ((SslHandshakeEvent) event.getData()).phase() == SslHandshakePhaseEnum.COMPLETE) {
                            capturedEvent.set((SslHandshakeEvent) event.getData());
                            eventLatch.countDown();
                        }
                        return true;
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<String> rcvDown, ProtoRcvQueue<String> sndUp, ProtoSndQueue<ByteBuf> sndDown) {
                        if (isRcv) {
                            return doDecoder1(context, rcvUp, rcvDown);
                        } else {
                            return doEncoder1(context, sndUp, sndDown);
                        }
                    }

                    @Override
                    public ProtoStatus onError(ProtoContext context, boolean isRcv, Throwable e, ProtoExceptionHolder eh) {
                        return ProtoStatus.Next;
                    }

                    @Override
                    public void onClose(ProtoContext context) {
                    }
                });
            };

            SslConfig clientConf = sslConfig();
            clientConf.setAppProtocol(new String[] { "http/2", "http/1.1" });
            ProtoInitializer clientStack = createProtoStack(clientConf);

            VrtSoConfig config = VrtSoConfig.asDefault();
            config.setAsynchronous(false);

            VrtSocketAddress vrtAddr = new VrtSocketAddress(0, true);
            VrtListen listen = (VrtListen) neta.bind(vrtAddr, serverStack, config);
            VrtChannel client = (VrtChannel) neta.connectSync(vrtAddr, clientStack, config);
            listen.waitAnyAccept();
            ThreadUtils.sleep(1000);

            boolean received = eventLatch.await(3, TimeUnit.SECONDS);
            assert received : "SslEvent should be received";
            assert capturedEvent.get() != null : "SslEvent should not be null";
            assert capturedEvent.get().context() != null : "SslContext should be available";
            assert StringUtils.equals("http/2", capturedEvent.get().context().getApplicationProtocol()) : "ALPN should be http/2";
        });
    }
}
