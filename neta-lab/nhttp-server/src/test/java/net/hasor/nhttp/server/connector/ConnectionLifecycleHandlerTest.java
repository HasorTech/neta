/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.connector;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.http.HttpHeaders;
import net.hasor.neta.codec.http.HttpRequest;
import net.hasor.neta.codec.http.websocket.WebSocketHandshakeEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class ConnectionLifecycleHandlerTest {
    private NetManager   network;
    private NetChannel   channel;
    private ProtoContext context;

    @BeforeEach
    public void open() throws Exception {
        NetConfig config = new NetConfig();
        config.setIoThreads(2);
        config.setTaskThreads(2);
        this.network = new NetManager(config);
        AtomicReference<ProtoContext> context = new AtomicReference<>();
        this.channel = this.network.connectSync(new VrtSocketAddress(1), init -> init.addLastDecoder("context", new ProtoHandler<ByteBuf, ByteBuf>() {
            @Override
            public void onInit(String name, int capacity, ProtoContext ctx) {
                context.set(ctx);
            }

            @Override
            public ProtoStatus onMessage(ProtoContext ctx, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                return ProtoStatus.Next;
            }
        }), VrtSoConfig.asServer());
        this.context = context.get();
        assertNotNull(this.context);
    }

    @AfterEach
    public void close() throws Exception {
        if (this.network != null) {
            this.network.shutdown();
        }
    }

    @Test
    public void rejectedAdmissionReleasesEveryQueuedBufferWithoutPublishing() {
        ConnectionLifecycleHandler handler = handler(true);
        ProtoQueue<ByteBuf> src = new ProtoQueue<>(2);
        ProtoQueue<ByteBuf> dst = new ProtoQueue<>(1);
        ByteBuf first = ByteBuf.wrap(new byte[] { 1 });
        ByteBuf second = ByteBuf.wrap(new byte[] { 2 });
        ByteBuf retainedOutput = ByteBuf.wrap(new byte[] { 3 });
        src.offerMessage(new ByteBuf[] { first, second });
        dst.offerMessage(retainedOutput);
        try {
            assertEquals(ProtoStatus.Abort, handler.onMessage(this.context, src, dst));
            assertFalse(src.hasMore());
            assertEquals(0, first.refCnt());
            assertEquals(0, second.refCnt());
            assertSame(retainedOutput, dst.peekMessage());
            assertEquals(1, retainedOutput.refCnt());
            assertEquals(ProtoStatus.Abort, handler.onMessage(this.context, src, dst));
        } finally {
            src.clearAndRelease();
            dst.clearAndRelease();
        }
    }

    @Test
    public void acceptedAdmissionPreservesInputWhenTheNextQueueIsFull() {
        ConnectionLifecycleHandler handler = handler(false);
        ProtoQueue<ByteBuf> src = new ProtoQueue<>(2);
        ProtoQueue<ByteBuf> dst = new ProtoQueue<>(1);
        ByteBuf first = ByteBuf.wrap(new byte[] { 1 });
        ByteBuf second = ByteBuf.wrap(new byte[] { 2 });
        src.offerMessage(new ByteBuf[] { first, second });
        try {
            assertEquals(ProtoStatus.Next, handler.onMessage(this.context, src, dst));
            assertSame(first, dst.peekMessage());
            assertSame(second, src.peekMessage());
            assertEquals(1, first.refCnt());
            assertEquals(1, second.refCnt());
            assertEquals(ProtoStatus.Next, handler.onMessage(this.context, src, dst));
            assertSame(second, src.peekMessage());

            dst.takeMessage().release();

            assertEquals(ProtoStatus.Next, handler.onMessage(this.context, src, dst));
            assertFalse(src.hasMore());
            assertSame(second, dst.peekMessage());
        } finally {
            src.clearAndRelease();
            dst.clearAndRelease();
            // The fixture still owns the second buffer if the handler failed to transfer it.
            if (second.refCnt() > 0) {
                second.release();
            }
        }

        assertEquals(0, first.refCnt());
        assertEquals(0, second.refCnt());
    }

    @Test
    public void laterGracefulCloseDoesNotReclassifyAnAcceptedConnection() throws Exception {
        ConnectionLifecycleHandler handler = handler(false);
        this.channel.close().get(3, TimeUnit.SECONDS);
        ProtoQueue<ByteBuf> src = new ProtoQueue<>(1);
        ProtoQueue<ByteBuf> dst = new ProtoQueue<>(1);
        ByteBuf bytes = ByteBuf.wrap(new byte[] { 1 });
        src.offerMessage(bytes);
        try {
            assertEquals(ProtoStatus.Next, handler.onMessage(this.context, src, dst));
            assertSame(bytes, dst.peekMessage());
            assertEquals(1, bytes.refCnt());
        } finally {
            src.clearAndRelease();
            dst.clearAndRelease();
        }
    }

    private ConnectionLifecycleHandler handler(boolean reject) {
        ConnectionLifecycleHandler handler = new ConnectionLifecycleHandler(new RequestDispatchCallback() {
            @Override
            public void onConnectionOpen(NetChannel channel) {
                if (reject) {
                    channel.close();
                }
            }

            @Override
            public void onConnectionClose(NetChannel channel) {
            }

            @Override
            public void onHttpRequest(ProtoContext context, HttpRequest line, HttpHeaders headers, BodyChannel body, ResponseSink response, NetChannel channel, boolean secure) {
                throw new AssertionError("unexpected decoded request");
            }

            @Override
            public void onWebSocketOpen(ProtoContext context, WebSocketHandshakeEvent event, NetChannel channel, boolean secure) {
                throw new AssertionError("unexpected WebSocket upgrade");
            }
        });
        handler.onActive(this.context);
        return handler;
    }
}
