/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.websocket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.DefaultHttpByteBuf;
import net.hasor.neta.codec.http.HttpByteBuf;
import net.hasor.neta.codec.http.HttpObject;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class WebSocketDecoderBufferOwnershipTest extends WebSocketFrameDecoderTestSupport {
    @Test
    public void testFrameDecoderReleasesConsumedHttpByteBufWrapper() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("ws-frame", new WebSocketFrameDecoder(WebSocketVersion.V13));
            }, VrtSoConfig.asServer());

            byte[] rfc6455Frame = buildRfc6455Frame(0x01, true, false, null, "owned".getBytes(StandardCharsets.UTF_8));
            ByteBuf wirePayload = ByteBufAllocator.DEFAULT.buffer(rfc6455Frame.length, Integer.MAX_VALUE);
            wirePayload.writeBytes(rfc6455Frame, 0, rfc6455Frame.length);
            wirePayload.markWriter();
            HttpByteBuf source = new DefaultHttpByteBuf(wirePayload);

            List<HttpObject> result = receiveAndIntBound(pipe, source);

            assertNull(source.content());
            assertTrue(wirePayload.isFree());
            assertEquals("owned", text((WebSocketFrame) result.get(0)));
        });
    }

    @Test
    public void testFrameDecoderMaskedViewKeepsPayloadReadableAfterSourceRelease() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("ws-frame", new WebSocketFrameDecoder(WebSocketVersion.V13));
            }, VrtSoConfig.asServer());

            byte[] rfc6455Frame = buildRfc6455Frame(0x01, true, true, new byte[] { 0x37, (byte) 0xFA, 0x21, 0x3D }, "masked-owned".getBytes(StandardCharsets.UTF_8));
            ByteBuf wirePayload = ByteBufAllocator.DEFAULT.buffer(rfc6455Frame.length, Integer.MAX_VALUE);
            wirePayload.writeBytes(rfc6455Frame, 0, rfc6455Frame.length);
            wirePayload.markWriter();
            HttpByteBuf source = new DefaultHttpByteBuf(wirePayload);

            List<HttpObject> result = receiveAndIntBound(pipe, source);

            assertNull(source.content());
            assertTrue(wirePayload.isFree());
            assertEquals("masked-owned", text((WebSocketFrame) result.get(0)));
        });
    }
}
