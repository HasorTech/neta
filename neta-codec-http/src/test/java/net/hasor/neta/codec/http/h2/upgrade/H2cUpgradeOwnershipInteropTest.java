/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2.upgrade;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoHelper;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.routing.ProtoRoutingControl;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.AbstractHttpTest;
import net.hasor.neta.codec.http.HttpServerDuplex;
import net.hasor.neta.codec.http.h2.Http2FrameDuplex;
import net.hasor.neta.codec.http.h2.Http2ObjectDuplex;
import net.hasor.neta.codec.http.routing.H2CUpgradeServerDuplex;
import net.hasor.neta.codec.http.routing.HttpAggregatorRoute;
import net.hasor.neta.codec.http.routing.HttpRouteDecoder;
import net.hasor.neta.codec.http.routing.HttpRouteKey;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.api.ContentResponse;
import org.eclipse.jetty.client.util.BytesContentProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "settings={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class H2cUpgradeOwnershipInteropTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { "AQ" }, new Object[] { "%%%" });
    }

    private final String settings;

    public H2cUpgradeOwnershipInteropTest(String settings) {
        this.settings = settings;
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rejectedJettyUpgradeReleasesRequestBody() throws Exception {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations();
        long bytes = metric.totalActiveBytes();
        NetManager manager = new NetManager();
        HttpClient peer = new HttpClient();
        Queue<Throwable> errors = new ConcurrentLinkedQueue<>();
        AtomicInteger requests = new AtomicInteger();

        try {
            int port = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                NetChannel channel = (NetChannel) ctx.getChannel();
                channel.subscribe(payload -> payload.isInbound() && payload.isSuccess(), SubscribeMode.SYNC, payload -> requests.incrementAndGet());
                channel.subscribe(payload -> !payload.isSuccess(), SubscribeMode.SYNC, payload -> {
                    errors.add(payload.getError());
                    channel.closeNow();
                });
                ProtoHelper.standard().nextDecoder("probe", new HttpRouteDecoder()).nextRouteAsStatic("route", new HttpAggregatorRoute(), routing -> {
                    ProtoRoutingControl control = routing.control();
                    routing.branch(HttpRouteKey.BRANCH_H2C, branch -> branch.nextDuplex("http", new HttpServerDuplex()).nextDuplex("upgrade", new H2CUpgradeServerDuplex(control))).branch(HttpRouteKey.BRANCH_H2, branch -> branch.nextDuplex("frames", new Http2FrameDuplex(true)).nextDuplex("messages", new Http2ObjectDuplex(true, control)));
                }).config(ctx);
            }, TcpProvider.newConfig()).getListenPort();
            peer.start();

            ContentResponse response = peer.POST("http://127.0.0.1:" + port + "/upgrade").header("Connection", "Upgrade, HTTP2-Settings").header("Upgrade", "h2c").header("HTTP2-Settings", this.settings).content(new BytesContentProvider("upgrade-body".getBytes(StandardCharsets.US_ASCII))).timeout(5, TimeUnit.SECONDS).send();
            assertEquals(400, response.getStatus());
            assertNull(response.getHeaders().get("Upgrade"));
            assertEquals("close", response.getHeaders().get("Connection"));
            assertEquals(0, requests.get(), "rejected upgrade must not publish a request");
            assertTrue(errors.isEmpty(), errors.toString());
        } finally {
            try {
                peer.stop();
            } finally {
                manager.shutdown();
            }
        }

        assertEquals(allocations, metric.totalActiveAllocations(), "rejected upgrade retains receive buffers");
        assertEquals(bytes, metric.totalActiveBytes());
    }
}
