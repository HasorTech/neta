/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.websocket;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class WebSocketControlReplyOwnershipTest {
    @Test
    public void failedSendOnOpenChannelKeepsQueuedControlForRecovery() throws Exception {
        verifyEncoderFailure(false);
    }

    @Test
    public void consumedControlIsNotReleasedTwiceAfterEncoderClosesChannel() throws Exception {
        verifyEncoderFailure(true);
    }

    private void verifyEncoderFailure(boolean consumeBeforeFailure) throws Exception {
        ByteBuf payload = ByteBuf.wrap(new byte[] { 1, 2, 3 });
        NetManager manager = new NetManager();
        AtomicReference<ProtoContext> endpoint = new AtomicReference<>();
        AtomicInteger calls = new AtomicInteger();

        try {
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), ctx -> {
                ctx.addLastEncoder("control", new ProtoHandler<WebSocketMessage, Object>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<WebSocketMessage> src, ProtoSndQueue<Object> dst) {
                        if (src.hasMore() && calls.getAndIncrement() == 0) {
                            if (consumeBeforeFailure) {
                                src.takeMessage().release();
                                context.getChannel().close();
                            }
                            throw new IllegalStateException("control encoder failure");
                        }

                        WebSocketMessage message;
                        while ((message = src.takeMessage()) != null)
                            message.release();

                        return ProtoStatus.Next;
                    }
                });
                ctx.addLastDecoder("application", new ProtoHandler<Object, Object>() {
                    @Override
                    public void onActive(ProtoContext context) {
                        endpoint.set(context);
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Object> src, ProtoSndQueue<Object> dst) {
                        return ProtoStatus.Next;
                    }
                });
            }, VrtSoConfig.asClient());
            Future<?> sent = InternalWebSocketMessage.of(0, WebSocketOpcode.PONG, payload.retain()).send(endpoint.get());
            assertThrows(ExecutionException.class, () -> sent.get(3, TimeUnit.SECONDS));
            assertNotNull(sent.getCause());
            if (consumeBeforeFailure) {
                channel.close().get();
            } else {
                assertFalse(channel.isClose());
                assertEquals(2, payload.refCnt(), "a failed send can still own queued input");
                endpoint.get().sendData(InternalWebSocketMessage.of(0, WebSocketOpcode.PONG, ByteBuf.EMPTY)).get();
            }
            assertEquals(1, payload.refCnt(), "only the test observer reference may remain");
        } finally {
            manager.shutdown();
            while (payload.refCnt() > 1)
                payload.release();
            payload.release();
        }
    }

    @Test
    public void closeObserverClosesChannelBeforeReplyAdmission() throws Exception {
        ByteBuf payload = ByteBuf.wrap(new byte[] { 3, (byte) 232 });
        NetManager manager = new NetManager();
        AtomicInteger observed = new AtomicInteger();
        AtomicInteger encoded = new AtomicInteger();

        try {
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), ctx -> {
                ctx.addLastEncoder("control", new ProtoHandler<WebSocketMessage, Object>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<WebSocketMessage> src, ProtoSndQueue<Object> dst) {
                        WebSocketMessage message;
                        while ((message = src.takeMessage()) != null) {
                            encoded.incrementAndGet();
                            message.release();
                        }

                        return ProtoStatus.Next;
                    }
                });
                ctx.addLastDecoder("messages", new WebSocketMessageDecoder());
                ctx.addLastDecoder("observer", new ProtoHandler<WebSocketMessage, Object>() {
                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event) {
                        if (event.getData() instanceof WebSocketCloseEvent) {
                            observed.incrementAndGet();
                            context.getChannel().close();
                        }
                        return true;
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<WebSocketMessage> src, ProtoSndQueue<Object> dst) {
                        return ProtoStatus.Next;
                    }
                });
            }, VrtSoConfig.asClient());
            channel.receiveData(WebSocketUtils.closeFrame(false, null, payload.retain()));
            channel.close().get();

            assertEquals(1, observed.get());
            assertEquals(0, encoded.get(), "closed channel must not accept a new reply");
            assertEquals(1, payload.refCnt(), "only the test observer reference may remain");
        } finally {
            manager.shutdown();
            while (payload.refCnt() > 1)
                payload.release();
            payload.release();
        }
    }
}
