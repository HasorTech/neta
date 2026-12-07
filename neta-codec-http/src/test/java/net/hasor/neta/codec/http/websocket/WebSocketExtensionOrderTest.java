/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.websocket;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

@ParameterizedClass(name = "reversed={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("orders")
public class WebSocketExtensionOrderTest extends AbstractWebSocketTest {
    public static Collection<Object[]> orders() {
        return Arrays.asList(new Object[] { false }, new Object[] { true });
    }

    private final boolean reversed;

    public WebSocketExtensionOrderTest(boolean reversed) {
        this.reversed = reversed;
    }

    @Test
    public void outgoingUsesNegotiatedOrder() throws Throwable {
        verify(false);
    }

    @Test
    public void incomingReversesNegotiatedOrder() throws Throwable {
        verify(true);
    }

    private void verify(boolean inbound) throws Throwable {
        autoCloseNeta(neta -> {
            OrderedTestExtension a = new OrderedTestExtension('A');
            OrderedTestExtension b = new OrderedTestExtension('B');
            List<WebSocketExtensionResult> results = InternalUtils.parseExtensions(this.reversed ? b.extensionName() + ", " + a.extensionName() : a.extensionName() + ", " + b.extensionName());
            List<WebSocketExtensionRuntime> extensions = InternalUtils.resolveRuntimeExtensions(results, WebSocketSettings.of(WebSocketVersion.V13).extensionSupport(a).extensionSupport(b));

            ProtoContext[] endpoint = new ProtoContext[1];
            openVirtualPipe(neta, ctx -> {
                endpoint[0] = ctx;
                new WebSocketRegistry().attach(ctx).bind(ctx, WebSocketRegistryKey.connectionScope(), new WebSocketContextImpl(true, null, 13, "/order", "localhost", null, results, extensions, null, null, null));
            }, VrtSoConfig.asServer());

            String encoded = (this.reversed ? "AB" : "BA") + "payload";
            ByteBuf bytes = ByteBuf.wrap((inbound ? encoded : "payload").getBytes(StandardCharsets.US_ASCII));
            ProtoQueue<WebSocketFrame> src = new ProtoQueue<>(1);
            ProtoQueue<WebSocketFrame> dst = new ProtoQueue<>(1);
            WebSocketFrame frame = WebSocketFrame.create(WebSocketOpcode.BINARY, true, false, inbound, inbound, false, null, bytes.retain());
            frame.streamId(7);
            src.offerMessage(frame);

            WebSocketExtensionDuplex handler = new WebSocketExtensionDuplex();
            try {
                handler.onMessage(endpoint[0], inbound, inbound ? src : null, inbound ? dst : null, inbound ? null : src, inbound ? null : dst);
                WebSocketFrame output = dst.takeMessage();
                assertNotNull(output);
                try {
                    assertEquals(inbound ? "payload" : encoded, output.content().getString(0, output.content().readableBytes(), StandardCharsets.US_ASCII));
                    assertEquals(!inbound, output.isRsv2());
                    assertEquals(!inbound, output.isRsv3());
                    assertEquals(7, output.streamId());
                } finally {
                    output.release();
                }
                assertEquals(1, bytes.refCnt());
            } finally {
                handler.onClose(endpoint[0]);
                src.clearAndRelease();
                dst.clearAndRelease();
                bytes.release();
            }
        });
    }
}
