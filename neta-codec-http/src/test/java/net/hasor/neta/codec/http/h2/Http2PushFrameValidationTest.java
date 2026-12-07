/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.HttpMethod;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ParameterizedClass(name = "slots={0},offset={1},padded={2},length={3},padding={4},error={5}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2PushFrameValidationTest extends AbstractHttp2Test {
    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (int slots : new int[] { 1, 16 }) {
            for (int offset : new int[] { 0, 7 }) {
                for (boolean padded : new boolean[] { false, true }) {
                    for (int size = 0; size < (padded ? 5 : 4); size++) {
                        result.add(new Object[] { slots, offset, padded, size, 0, Http2ErrorCode.FRAME_SIZE_ERROR });
                    }
                }
                for (int padding : new int[] { 1, 2, 3, 4, 5, 255 }) {
                    result.add(new Object[] { slots, offset, true, 5, padding, Http2ErrorCode.PROTOCOL_ERROR });
                }
            }
        }

        return result;
    }

    private final int     slots;
    private final int     offset;
    private final boolean padded;
    private final int     length;
    private final int     padding;
    private final long    error;

    public Http2PushFrameValidationTest(int slots, int offset, boolean padded, int length, int padding, long error) {
        this.slots = slots;
        this.offset = offset;
        this.padded = padded;
        this.length = length;
        this.padding = padding;
        this.error = error;
    }

    @Test
    public void malformedPromiseClosesWithoutPublishingAPush() throws Throwable {
        autoCloseNeta(neta -> {
            ProtoConfig config = new ProtoConfig();
            config.setRcvSlotSize(this.slots);
            config.setSndSlotSize(this.slots);
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("http", config, new Http2ObjectDuplex(false)), VrtSoConfig.asClient());
            try {
                prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/");
                byte[] bytes = new byte[this.offset + this.length + 8];
                java.util.Arrays.fill(bytes, (byte) 0x7f);
                java.util.Arrays.fill(bytes, this.offset, this.offset + this.length, (byte) 0);
                if (this.length > 0 && this.padded) {
                    bytes[this.offset] = (byte) this.padding;
                }
                if (this.length >= 5) {
                    bytes[this.offset + 4] = 2;
                }
                int flags = Http2Flags.END_HEADERS | (this.padded ? Http2Flags.PADDED : 0);
                assertTrue(receiveAndIntBound(pipe, new Http2Frame(Http2FrameType.PUSH_PROMISE, flags, 1, bytes, this.offset, this.length)).isEmpty());
                assertGoAway(pipe, 0, this.error, null);
                assertNull(findEvent(pipe.channelEvents(), Http2PushPromiseEvent.class));
                pipe.channel().close().get(5, TimeUnit.SECONDS);
            } finally {
                pipe.channel().closeNow();
                free(drainQueue(pipe.channelInbound()));
                free(drainQueue(pipe.channelOutbound()));
            }
        });
    }
}
