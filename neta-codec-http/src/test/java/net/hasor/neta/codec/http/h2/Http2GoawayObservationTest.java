/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.HttpMethod;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ParameterizedClass(name = "server={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("roles")
public class Http2GoawayObservationTest extends AbstractHttp2Test {
    public static Collection<Object[]> roles() {
        return Arrays.asList(new Object[] { true }, new Object[] { false });
    }

    private final boolean server;

    public Http2GoawayObservationTest(boolean server) {
        this.server = server;
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void goawayAssertionWaitsForTheBufferedControlFrame() throws Throwable {
        autoCloseNeta(manager -> {
            AtomicBoolean blocked = new AtomicBoolean(true);
            CountDownLatch queued = new CountDownLatch(1);
            ProtoHandler<Http2Frame, Http2Frame> gate = (context, src, dst) -> {
                while (src.hasMore() && dst.hasSlot()) {
                    if (blocked.get() && src.peekMessage().type() == Http2FrameType.GOAWAY) {
                        queued.countDown();
                        return ProtoStatus.Stop;
                    }
                    assertTrue(dst.offerMessage(src.takeMessage()));
                }
                return ProtoStatus.Next;
            };
            VirtualPipe pipe = openVirtualPipe(manager, ctx -> {
                ctx.addLastEncoder("gate", gate);
                ctx.addLast("h2", new Http2ObjectDuplex(server, Http2Settings.defaultLocalSettings(server).maxHeaderListSize(0)));
            }, server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
            ExecutorService verifier = Executors.newSingleThreadExecutor();
            Future<?> check = null;

            try {
                if (!server) {
                    prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/");
                }
                free(receiveAndIntBound(pipe, Http2Frame.headers(1, 5, new byte[] { (byte) (server ? 0x82 : 0x88) })));

                assertTrue(queued.await(5, TimeUnit.SECONDS));
                assertTrue(pipe.channel().isClose(), "closure starts before pending protocol output drains");

                CountDownLatch checking = new CountDownLatch(1);
                check = verifier.submit(() -> {
                    checking.countDown();
                    assertGoAway(pipe, 0, Http2ErrorCode.ENHANCE_YOUR_CALM, "header list");
                    return null;
                });
                assertTrue(checking.await(5, TimeUnit.SECONDS));
                Future<?> pending = check;
                assertThrows(TimeoutException.class, () -> pending.get(100, TimeUnit.MILLISECONDS));

                // Releasing the writer allows the pending GOAWAY assertion to observe the frame.
                blocked.set(false);
                check.get(5, TimeUnit.SECONDS);

                assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
            } finally {
                blocked.set(false);
                if (check != null && !check.isDone()) {
                    check.cancel(true);
                }
                verifier.shutdownNow();
                assertTrue(verifier.awaitTermination(5, TimeUnit.SECONDS));
                pipe.channel().close().get(5, TimeUnit.SECONDS);
                free(drainQueue(pipe.channelOutbound()));
                free(drainQueue(pipe.channelInbound()));
            }
        });
    }
}
