/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.websocket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.InputEndTestSupport;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "inbound={0},compression={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class WebSocketExtensionBackpressureTest extends AbstractWebSocketTest {
    private final InputEndTestSupport eofDriver = new InputEndTestSupport();

    public static Collection<Object[]> modes() {
        return Arrays.asList(new Object[] { false, false }, new Object[] { true, false }, new Object[] { false, true }, new Object[] { true, true });
    }

    private final boolean inbound;
    private final boolean compression;

    public WebSocketExtensionBackpressureTest(boolean inbound, boolean compression) {
        this.inbound = inbound;
        this.compression = compression;
    }

    private enum Completion {
        DELIVER,
        CLOSE,
        ERROR,
        EOF
    }

    @Test
    public void fullOutputLeavesInputQueued() throws Throwable {
        verify(true, false, Completion.DELIVER);
    }

    @Test
    public void oneSlotPreservesBothMessagesAndDictionary() throws Throwable {
        verify(false, false, Completion.DELIVER);
    }

    @Test
    public void reservationRetriesWithoutRepeatingTheTransformation() throws Throwable {
        verify(false, true, Completion.DELIVER);
    }

    @Test
    public void closingReservedOutputReleasesThePendingFrame() throws Throwable {
        verify(false, true, Completion.CLOSE);
    }

    @Test
    public void errorReleasesThePendingFrameWithoutConsumingQueuedInput() throws Throwable {
        verify(false, true, Completion.ERROR);
    }

    @Test
    public void inputEofDrainsInboundAndPreservesPendingOutbound() throws Throwable {
        verify(false, true, Completion.EOF);
    }

    @Test
    public void laterExtensionFailureReleasesLastTransformedFrame() throws Throwable {
        autoCloseNeta(neta -> {
            WebSocketSettings settings = WebSocketSettings.of(WebSocketVersion.V13).usePerMessageDeflateDefaults();
            List<WebSocketExtensionResult> results = this.compression ? InternalUtils.parseExtensions("permessage-deflate") : List.of();
            List<WebSocketExtensionRuntime> extensions = new ArrayList<>(InternalUtils.resolveRuntimeExtensions(results, settings));
            List<WebSocketExtensionRuntime> peer = InternalUtils.resolveRuntimeExtensions(results, settings);
            AtomicReference<ByteBuf> observed = new AtomicReference<>();

            // The failing extension must run after compression in either direction.
            extensions.add(this.inbound ? 0 : extensions.size(), new WebSocketExtensionRuntime() {
                @Override
                public WebSocketExtensionResult negotiatedExtension() {
                    return new WebSocketExtensionResult("test-failure");
                }

                @Override
                public boolean handlesInboundFrame(WebSocketFrame frame) {
                    return true;
                }

                @Override
                public boolean handlesOutboundFrame(WebSocketFrame frame) {
                    return true;
                }

                @Override
                public WebSocketFrame decodeFrame(ProtoContext context, WebSocketFrame frame) {
                    return failFrame(frame);
                }

                @Override
                public WebSocketFrame encodeFrame(ProtoContext context, WebSocketFrame frame) {
                    return failFrame(frame);
                }

                private WebSocketFrame failFrame(WebSocketFrame frame) {
                    observed.set(frame.content().retain());
                    throw new IllegalStateException("extension failure");
                }
            });

            ProtoContext[] endpoint = new ProtoContext[1];
            openVirtualPipe(neta, ctx -> {
                endpoint[0] = ctx;
                new WebSocketRegistry().attach(ctx).bind(ctx, WebSocketRegistryKey.connectionScope(), new WebSocketContextImpl(true, null, 13, "/queue", "localhost", null, results, extensions, null, null, null));
            }, VrtSoConfig.asServer());

            WebSocketExtensionDuplex handler = new WebSocketExtensionDuplex();
            ProtoQueue<WebSocketFrame> src = new ProtoQueue<>(1);
            ProtoQueue<WebSocketFrame> dst = new ProtoQueue<>(1);
            WebSocketFrame frame = WebSocketUtils.textFrame("extension failure payload");
            if (this.inbound && this.compression) {
                WebSocketFrame compressed = peer.get(0).encodeFrame(endpoint[0], frame);
                frame.release();
                frame = compressed;
            }
            src.offerMessage(frame);
            try {
                try {
                    process(handler, endpoint[0], src, dst);
                    fail("extension must fail");
                } catch (IllegalStateException failure) {
                    assertEquals("extension failure", failure.getMessage());
                }

                assertFalse(src.hasMore());
                assertFalse(dst.hasMore());
                assertNotNull(observed.get());
                assertEquals(1, observed.get().refCnt(), "only the observer reference may remain");
            } finally {
                handler.onClose(endpoint[0]);
                src.clearAndRelease();
                dst.clearAndRelease();
                for (WebSocketExtensionRuntime runtime : peer)
                    runtime.close();
                ByteBuf retained = observed.get();
                if (retained != null) {
                    while (retained.refCnt() > 1)
                        retained.release();
                    retained.release();
                }
            }
        });
    }

    private void verify(boolean prefilled, boolean reserve, Completion completion) throws Throwable {
        autoCloseNeta(neta -> {
            long before = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
            WebSocketSettings settings = WebSocketSettings.of(WebSocketVersion.V13).usePerMessageDeflateDefaults();
            List<WebSocketExtensionResult> results = this.compression ? InternalUtils.parseExtensions("permessage-deflate") : List.of();
            List<WebSocketExtensionRuntime> extensions = InternalUtils.resolveRuntimeExtensions(results, settings);
            List<WebSocketExtensionRuntime> peer = InternalUtils.resolveRuntimeExtensions(results, settings);

            ProtoContext[] endpoint = new ProtoContext[1];
            openVirtualPipe(neta, ctx -> {
                endpoint[0] = ctx;
                new WebSocketRegistry().attach(ctx).bind(ctx, WebSocketRegistryKey.connectionScope(), new WebSocketContextImpl(true, null, 13, "/queue", "localhost", null, results, extensions, null, null, null));
            }, VrtSoConfig.asServer());

            WebSocketExtensionDuplex handler = new WebSocketExtensionDuplex();
            ProtoQueue<WebSocketFrame> src = new ProtoQueue<>(2);
            ReservingOutput dst = new ReservingOutput();
            String[] messages = completion == Completion.EOF ? new String[] { "pending-at-eof" } : new String[] { "shared-dictionary-shared-dictionary-first", "shared-dictionary-shared-dictionary-second" };

            try {
                for (String text : messages) {
                    WebSocketFrame frame = WebSocketUtils.textFrame(text);
                    if (this.inbound && this.compression) {
                        WebSocketFrame compressed = peer.get(0).encodeFrame(endpoint[0], frame);
                        frame.release();
                        frame = compressed;
                    }
                    src.offerMessage(frame);
                }
                if (prefilled) {
                    dst.offerMessage(WebSocketUtils.pongFrame());
                }
                dst.reserve = reserve;
                process(handler, endpoint[0], src, dst);
                assertEquals(prefilled ? messages.length : messages.length - 1, src.queueSize(), "only an available output slot permits a new transformation");
                if (completion == Completion.EOF) {
                    ProtoQueue<WebSocketFrame> empty = new ProtoQueue<>(1);
                    assertEquals(ProtoStatus.Next, eofDriver.process(handler, endpoint[0], this.inbound ? src : empty, this.inbound ? dst : empty, this.inbound ? empty : src, this.inbound ? empty : dst));
                }
                if (prefilled || reserve) {
                    dst.clearAndRelease();
                }
                if (completion == Completion.ERROR) {
                    handler.onError(endpoint[0], this.inbound, new IllegalStateException("reset pending output"), () -> fail("the handler must not swallow this error"));
                    assertEquals(1, src.queueSize());
                } else if (completion != Completion.CLOSE) {
                    for (String expected : messages) {
                        if (!dst.hasMore()) {
                            if (completion == Completion.EOF && this.inbound) {
                                assertEquals(ProtoStatus.Next, eofDriver.process(handler, endpoint[0], src, dst, null, null));
                                assertTrue(eofDriver.isComplete(handler));
                            } else {
                                process(handler, endpoint[0], src, dst);
                            }
                        }
                        WebSocketFrame frame = dst.takeMessage();
                        assertNotNull(frame);
                        if (!this.inbound && this.compression) {
                            WebSocketFrame decoded = peer.get(0).decodeFrame(endpoint[0], frame);
                            frame.release();
                            frame = decoded;
                        }
                        try {
                            assertEquals(expected, frame.content().getString(0, frame.content().readableBytes(), StandardCharsets.UTF_8));
                        } finally {
                            frame.release();
                        }
                    }
                    assertFalse(src.hasMore());
                }
            } finally {
                handler.onClose(endpoint[0]);
                src.clearAndRelease();
                dst.clearAndRelease();
                for (WebSocketExtensionRuntime runtime : peer)
                    runtime.close();
            }
            assertEquals(before, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations(), "extensions must release local output on delivery or close");
        });
    }

    private void process(WebSocketExtensionDuplex handler, ProtoContext context, ProtoQueue<WebSocketFrame> src, ProtoQueue<WebSocketFrame> dst) throws Throwable {
        handler.onMessage(context, this.inbound, this.inbound ? src : null, this.inbound ? dst : null, this.inbound ? null : src, this.inbound ? null : dst);
    }

    private static final class ReservingOutput extends ProtoQueue<WebSocketFrame> {
        private boolean reserve;

        private ReservingOutput() {
            super(1);
        }

        @Override
        public boolean offerMessage(WebSocketFrame frame) {
            if (this.reserve) {
                this.reserve = false;
                assertTrue(subQueue("reservation").offerMessage(WebSocketUtils.pongFrame()));
            }
            return super.offerMessage(frame);
        }
    }
}
