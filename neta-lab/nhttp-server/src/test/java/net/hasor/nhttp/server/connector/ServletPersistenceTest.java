/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.connector;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.nhttp.server.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "version={0},routed={1},async={2}", quoteTextArguments = false)
@MethodSource("parameters")
public class ServletPersistenceTest {
    private final String  version;
    private final boolean routed;
    private final boolean async;

    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (String version : new String[] { "HTTP/1.0", "HTTP/1.1" }) {
            for (boolean routed : new boolean[] { false, true }) {
                for (boolean async : new boolean[] { false, true })
                    result.add(new Object[] { version, routed, async });
            }
        }

        return result;
    }

    public ServletPersistenceTest(String version, boolean routed, boolean async) {
        this.version = version;
        this.routed = routed;
        this.async = async;
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void keepAliveInsideATokenListRemainsPersistent() throws Exception {
        verify("Connection: x-hop, KeEp-AlIvE\r\n", "keep-alive", true);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void keepAliveInALaterFieldRemainsPersistent() throws Exception {
        verify("Connection: x-hop\r\nConnection: keep-alive\r\n", "keep-alive", true);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void extensionOptionsDoNotChangeTheVersionDefault() throws Exception {
        verify("Connection: x-hop\r\n", "keep-alive", StringUtils.equals(this.version, "HTTP/1.1"));
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void absentConnectionUsesTheVersionDefault() throws Exception {
        verify("", "keep-alive", StringUtils.equals(this.version, "HTTP/1.1"));
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closeInALaterFieldOverridesKeepAlive() throws Exception {
        verify("Connection: keep-alive\r\nConnection: ClOsE\r\n", "keep-alive", false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closeInATokenListOverridesKeepAlive() throws Exception {
        verify("Connection: keep-alive, close\r\n", "keep-alive", false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void responseCloseOverridesAPersistentRequest() throws Exception {
        verify("Connection: keep-alive\r\n", "close", false);
    }

    private void verify(String requestHeaders, String responseConnection, boolean persistent) throws Exception {
        ExecutorService workers = Executors.newSingleThreadExecutor();
        NetaHttpServer server = new NetaHttpServer().http2(this.routed).executor(workers);
        AtomicInteger requests = new AtomicInteger();
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        CountDownLatch firstResponse = new CountDownLatch(1);
        CountDownLatch closed = new CountDownLatch(1);
        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                requests.incrementAndGet();
                response.setHeader("Connection", responseConnection);
                response.write("complete");
                if (async) {
                    AsyncContext context = request.startAsync();
                    context.setTimeout(0);
                    context.complete();
                }
            }
        });
        try {
            NetListen listener = ServletTestTransport.start(server, false);

            VrtChannel channel = (VrtChannel) server.getNetManager().connectSync(new VrtSocketAddress(1), listener.getInitializer(), VrtSoConfig.asServer());
            channel.onClose(ignored -> closed.countDown());
            channel.subscribe(p -> p.isOutbound() && p.isSuccess(), SubscribeMode.SYNC, p -> {
                if (p.getData() instanceof ByteBuf bytes) {
                    synchronized (output) {
                        output.writeBytes(bytes.asByteArray());
                        if (firstResponse.getCount() > 0 && output.toString(StandardCharsets.US_ASCII).endsWith("complete")) {
                            firstResponse.countDown();
                        }
                    }
                }
            });

            ByteBuf first = input(requestHeaders);
            channel.receiveData(first);
            workers.submit(() -> {
            }).get(3, TimeUnit.SECONDS);

            assertEquals(1, requests.get());
            assertEquals(0, first.refCnt());
            assertTrue(firstResponse.await(3, TimeUnit.SECONDS), "the first response body did not reach the transport");
            if (persistent) {
                assertFalse(channel.isClose(), "container cleanup overrode codec persistence");

                ByteBuf second = input("Connection: close\r\n");
                channel.receiveData(second);
                workers.submit(() -> {
                }).get(3, TimeUnit.SECONDS);

                assertEquals(2, requests.get());
                assertEquals(0, second.refCnt());
            }
            assertTrue(closed.await(3, TimeUnit.SECONDS), "the nonpersistent response did not close");
            synchronized (output) {
                String wire = output.toString(StandardCharsets.US_ASCII);
                assertEquals(persistent ? 2 : 1, wire.split("complete", -1).length - 1);
                assertTrue(wire.endsWith("complete"), wire);
            }
        } finally {
            try {
                server.stop();
            } finally {
                workers.shutdownNow();
                assertTrue(workers.awaitTermination(3, TimeUnit.SECONDS));
            }
        }
    }

    private ByteBuf input(String headers) {
        return ByteBuf.wrap(("GET /probe " + this.version + "\r\nHost: localhost\r\n" + headers + "\r\n").getBytes(StandardCharsets.US_ASCII));
    }
}
