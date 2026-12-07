/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.connector;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.http.websocket.WebSocketFrame;
import net.hasor.neta.codec.http.websocket.WebSocketInboundHandler;
import net.hasor.neta.codec.http.websocket.WebSocketMessage;
import net.hasor.neta.codec.http.websocket.WebSocketOpcode;
import net.hasor.nhttp.server.WebSocketHandler;
import net.hasor.nhttp.server.WebSocketSession;
import net.hasor.nhttp.server.internal.DefaultWebSocketSession;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

/** Owned frames must not escape string/byte-array application callbacks. */

@ParameterizedClass(autoCloseArguments = false, name = "opcode={0}, mode={1}", quoteTextArguments = false)
@MethodSource("parameters")
public class WebSocketFrameOwnershipTest {

    public static Collection<Object[]> parameters() {
        List<Object[]> cases = new ArrayList<>();
        for (WebSocketOpcode opcode : WebSocketOpcode.values())
            cases.add(new Object[] { opcode, "normal" });
        cases.add(new Object[] { WebSocketOpcode.CLOSE, "empty-close" });
        for (String mode : new String[] { "missing-handler", "missing-session", "callback-exception", "callback-error", "error-callback-exception", "close-in-callback" })
            cases.add(new Object[] { WebSocketOpcode.TEXT, mode });
        for (WebSocketOpcode opcode : new WebSocketOpcode[] { WebSocketOpcode.BINARY, WebSocketOpcode.CLOSE }) {
            cases.add(new Object[] { opcode, "callback-exception" });
            cases.add(new Object[] { opcode, "callback-error" });
        }
        for (WebSocketOpcode opcode : new WebSocketOpcode[] { WebSocketOpcode.TEXT, WebSocketOpcode.BINARY, WebSocketOpcode.PING }) {
            cases.add(new Object[] { opcode, "consumed-prefix" });
            cases.add(new Object[] { opcode, "consumed-prefix-utf8" });
        }

        return cases;
    }

    private final WebSocketOpcode opcode;
    private final String          mode;

    public WebSocketFrameOwnershipTest(WebSocketOpcode opcode, String mode) {
        this.opcode = opcode;
        this.mode = mode;
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void dequeuedFrameReleasesOnlyItsOwnedPayloadReference() throws Throwable {
        NetManager manager = new NetManager();
        String expectedText = StringUtils.equals(this.mode, "consumed-prefix-utf8") ? "\u4f60\u597d\ud83d\ude80" : "ok";
        byte[] bytes = StringUtils.equals(this.mode, "empty-close") ? new byte[] { 0 } : this.opcode == WebSocketOpcode.CLOSE ? new byte[] { 3, (byte) 232 } : expectedText.getBytes(StandardCharsets.UTF_8);
        boolean consumedPrefix = this.mode.startsWith("consumed-prefix");
        byte[] storage = consumedPrefix ? new byte[bytes.length + 3] : bytes;
        if (consumedPrefix) {
            System.arraycopy(bytes, 0, storage, 3, bytes.length);
        }
        ByteBuf content = ByteBuf.wrap(storage);
        if (StringUtils.equals(this.mode, "empty-close")) {
            content.skipReadableBytes(1);
        }
        if (consumedPrefix) {
            content.skipReadableBytes(3);
        }
        WebSocketFrame frame = WebSocketFrame.create(this.opcode, true, true, new byte[4], content);
        content.retain();
        AtomicInteger callbacks = new AtomicInteger();
        AtomicInteger closeCode = new AtomicInteger();

        try {
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), ctx -> {
                WebSocketHandler handler = new WebSocketHandler() {
                    private void accepted(WebSocketSession session) {
                        callbacks.incrementAndGet();
                        if (StringUtils.equals(mode, "close-in-callback")) {
                            ctx.getChannel().closeNow();
                        }
                        if (StringUtils.equals(mode, "callback-error")) {
                            throw new AssertionError("callback error");
                        }
                        if (StringUtils.equals(mode, "callback-exception") || StringUtils.equals(mode, "error-callback-exception")) {
                            throw new IllegalStateException("callback exception");
                        }
                    }

                    @Override
                    public void onMessage(WebSocketSession session, String text) {
                        assertEquals(expectedText, text);
                        accepted(session);
                    }

                    @Override
                    public void onMessage(WebSocketSession session, byte[] data) {
                        assertArrayEquals(bytes, data);
                        accepted(session);
                    }

                    @Override
                    public void onClose(WebSocketSession session, int code, String reason) {
                        closeCode.set(code);
                        accepted(session);
                    }

                    @Override
                    public void onError(WebSocketSession session, Throwable cause) {
                        if (StringUtils.equals(mode, "error-callback-exception")) {
                            throw new IllegalStateException("error callback exception");
                        }
                    }
                };
                if (!StringUtils.equals(mode, "missing-handler")) {
                    ctx.rootContext(WebSocketHandler.class, handler);
                }
                if (!StringUtils.equals(mode, "missing-session")) {
                    ctx.rootContext(WebSocketSession.class, new DefaultWebSocketSession(ctx, (NetChannel) ctx.getChannel(), 0, "/ownership", null));
                }
                ctx.addLastDecoder("messages", new WebSocketInboundHandler(true, 1024));
                ctx.addLastDecoder("application", new WebSocketMessageHandler());
            }, VrtSoConfig.asServer());
            CompletableFuture<WebSocketOpcode> emitted = new CompletableFuture<>();
            CompletableFuture<byte[]> emittedPayload = new CompletableFuture<>();
            channel.subscribe(p -> p.isSuccess() && p.isOutbound(), SubscribeMode.SYNC, p -> {
                WebSocketMessage sent = (WebSocketMessage) p.getData();
                byte[] payload = new byte[sent.content().readableBytes()];
                sent.content().getBytes(0, payload);
                emittedPayload.complete(payload);
                emitted.complete(sent.type());
            });

            channel.receiveData(frame);
            assertFalse(content.isFree());
            if (this.mode.startsWith("missing")) {
                assertEquals(0, callbacks.get());
            } else if (this.opcode == WebSocketOpcode.TEXT || this.opcode == WebSocketOpcode.BINARY || this.opcode == WebSocketOpcode.CLOSE) {
                assertTrue(callbacks.get() > 0, "application callback was not reached");
            }
            if (StringUtils.equals(this.mode, "empty-close")) {
                assertEquals(1005, closeCode.get());
            }
            if (this.opcode == WebSocketOpcode.CLOSE || this.opcode == WebSocketOpcode.PING) {
                assertEquals(this.opcode == WebSocketOpcode.PING ? WebSocketOpcode.PONG : WebSocketOpcode.CLOSE, emitted.get(3, TimeUnit.SECONDS));
                if (this.opcode == WebSocketOpcode.PING) {
                    assertArrayEquals(bytes, emittedPayload.get(3, TimeUnit.SECONDS));
                }
            }
            manager.shutdown();
            assertEquals(1, content.refCnt(), "only the explicitly retained test reference survives completed sends");
        } finally {
            try {
                manager.shutdown();
            } finally {
                content.release();
            }
        }
    }
}
