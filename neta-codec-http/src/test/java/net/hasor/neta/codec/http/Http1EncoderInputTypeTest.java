/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "request={0},oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1EncoderInputTypeTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { true, true }, new Object[] { true, false }, new Object[] { false, true }, new Object[] { false, false });
    }

    private final boolean request;
    private final boolean oneSlot;

    public Http1EncoderInputTypeTest(boolean request, boolean oneSlot) {
        this.request = request;
        this.oneSlot = oneSlot;
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void invalidTypeIsReleasedAndDoesNotHoldGracefulCloseOpen() throws Throwable {
        reject(false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void invalidTransparentObjectIsReleasedAndDoesNotHoldGracefulCloseOpen() throws Throwable {
        reject(true);
    }

    private void reject(boolean transparent) throws Throwable {
        autoCloseNeta(manager -> {
            VirtualPipe pipe = openVirtualPipe(manager, ctx -> {
                ProtoConfig limits = new ProtoConfig();
                if (this.oneSlot) {
                    limits.setSndSlotSize(1);
                }
                if (this.request) {
                    ctx.addLastEncoder("http", limits, new HttpRequestEncoder());
                } else {
                    ctx.addLastEncoder("http", limits, new HttpResponseEncoder());
                }
            }, this.request ? VrtSoConfig.asClient() : VrtSoConfig.asServer());

            ByteBuf first = ascii("not-an-http-object");
            ByteBuf second = this.oneSlot ? ByteBuf.EMPTY : ascii("also-not-an-http-object");

            try {
                if (transparent) {
                    pipe.channel().findProtoContext(HttpContextImpl.class).switchTransparentMode(true);
                }
                Object firstMessage = transparent ? new DefaultHttpContent(first) : first;
                Object secondMessage = transparent ? new DefaultHttpContent(second) : second;

                try {
                    pipe.channel().sendData(this.oneSlot ? new Object[] { firstMessage } : new Object[] { firstMessage, secondMessage }).get(5, TimeUnit.SECONDS);
                    fail("invalid input accepted");
                } catch (ExecutionException expected) {
                    assertInstanceOf(HttpProtocolStateException.class, expected.getCause(), expected.toString());
                }

                pipe.channel().close().get(5, TimeUnit.SECONDS);

                assertTrue(pipe.channelOutbound().isEmpty());
                assertEquals(0, first.refCnt());
                if (!this.oneSlot) {
                    assertEquals(0, second.refCnt());
                }
            } finally {
                pipe.channel().closeNow();
                free(drainQueue(pipe.channelInbound()));
                free(drainQueue(pipe.channelOutbound()));
            }
        });
    }
}
