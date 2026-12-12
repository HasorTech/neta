/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.framing;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.ProtoHelper;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.AbstractHttpTest;
import net.hasor.neta.codec.http.FullHttpRequest;
import net.hasor.neta.codec.http.HttpRequestAggregator;
import net.hasor.neta.codec.http.HttpServerDuplex;
import net.hasor.neta.codec.http.routing.HttpAggregatorRoute;
import net.hasor.neta.codec.http.routing.HttpRouteDecoder;
import net.hasor.neta.codec.http.routing.HttpRouteKey;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

public class Http1RequestLineOverflowTest extends AbstractHttpTest {
    private static final int LIMIT = 32;

    @ParameterizedTest
    @CsvSource({ "false,1", "false,16", "true,1", "true,16" })
    public void overlongMethodIs501AtEveryInputSplit(boolean routed, int slots) throws Throwable {
        String method = "A-b+9_".repeat(6);
        verifyAtEverySplit(routed, slots, request(method, "/x"), 501, null);
        verifyAtEverySplit(routed, slots, request("a" + method, "/x"), 501, null);
        verifyAtEverySplit(routed, slots, request("PRI-" + method, "/x"), 501, null);
    }

    @ParameterizedTest
    @CsvSource({ "false,1", "false,16", "true,1", "true,16" })
    public void longTargetOrCompositeLineRemains414(boolean routed, int slots) throws Throwable {
        verifyAtEverySplit(routed, slots, request("GET", "/" + "x".repeat(LIMIT)), 414, null);
        verifyAtEverySplit(routed, slots, request("A".repeat(LIMIT), "/x"), 414, null);
    }

    @ParameterizedTest
    @CsvSource({ "false,1", "false,16", "true,1", "true,16" })
    public void acceptsExactLengthWithSplitCrLf(boolean routed, int slots) throws Throwable {
        String method = "A-b+9_".repeat(3) + "XY";
        String exact = request(method, "/x");
        assertEquals(LIMIT, exact.indexOf("\r\n"));
        verifyAtEverySplit(routed, slots, exact, 0, method);
        String target = "/" + "x".repeat(LIMIT - 14);
        assertEquals(LIMIT, request("PRI", target).indexOf("\r\n"));
        verifyAtEverySplit(routed, slots, request("PRI", target), 0, "PRI");
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    public void rejectsAtFirstExcessWithoutWaitingForLineEnd(boolean routed) throws Throwable {
        autoCloseNeta(manager -> {
            for (boolean method : List.of(true, false)) {
                VirtualPipe pipe = openVirtualPipe(manager, pipeline(routed, 1), VrtSoConfig.asServer());
                try {
                    String prefix = method ? "A".repeat(LIMIT) : "GET /" + "a".repeat(LIMIT - 5);
                    free(receiveAndIntBound(pipe, ascii(prefix)));
                    assertTrue(pipe.channelOutbound().isEmpty(), "line rejected while still exactly at the limit");
                    assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());

                    free(receiveAndIntBound(pipe, ascii("A")));
                    assertStatus(pipe, method ? 501 : 414, "before any end-of-line bytes");
                } finally {
                    free(drainQueue(pipe.channelOutbound()));
                    pipe.channel().closeNow();
                }
            }
        });
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    public void realTcpReturnsDistinctStatusesAndCloses(boolean routed) throws Throwable {
        autoCloseNeta(manager -> {
            int port = manager.bind(new InetSocketAddress("127.0.0.1", 0), pipeline(routed, 1), TcpProvider.newConfig()).getListenPort();
            String[] wires = { request("A".repeat(LIMIT + 1), "/x"), request("GET", "/" + "a".repeat(LIMIT)) };
            int[] statuses = { 501, 414 };
            for (int i = 0; i < wires.length; i++) {
                try (Socket peer = new Socket("127.0.0.1", port)) {
                    peer.setSoTimeout(3000);
                    peer.getOutputStream().write(wires[i].substring(0, LIMIT).getBytes(StandardCharsets.US_ASCII));
                    peer.getOutputStream().flush();
                    peer.getOutputStream().write(wires[i].substring(LIMIT).getBytes(StandardCharsets.US_ASCII));
                    peer.getOutputStream().flush();
                    BufferedReader input = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.US_ASCII));
                    String status = input.readLine();
                    assertNotNull(status, "peer closed without response");
                    assertTrue(status.startsWith("HTTP/1.1 " + statuses[i] + " "), status);
                    boolean closed = false;
                    String line;
                    while ((line = input.readLine()) != null && !line.isEmpty()) {
                        if (StringUtils.equalsIgnoreCase(line, "Connection: close")) {
                            closed = true;
                        }
                    }
                    assertTrue(closed, "terminal response should declare close");
                    assertEquals(-1, input.read());
                }
            }
        });
    }

    private static String request(String method, String target) {
        return method + " " + target + " HTTP/1.1\r\nHost: localhost\r\n\r\n";
    }

    private void verifyAtEverySplit(boolean routed, int slots, String wire, int status, String expectedMethod) throws Throwable {
        autoCloseNeta(manager -> {
            for (int split = 0; split <= wire.length(); split++) {
                VirtualPipe pipe = openVirtualPipe(manager, pipeline(routed, slots), VrtSoConfig.asServer());
                List<Object> requests = new ArrayList<>();
                try {
                    requests.addAll(receiveAndIntBound(pipe, ascii(wire.substring(0, split))));
                    if (split < wire.length() && pipe.channelOutbound().isEmpty() && !pipe.channel().isClose()) {
                        requests.addAll(receiveAndIntBound(pipe, ascii(wire.substring(split))));
                    }

                    String where = "routed=" + routed + ", slots=" + slots + ", split=" + split;
                    if (status == 0) {
                        assertEquals(1, requests.size(), where);
                        FullHttpRequest request = assertInstanceOf(FullHttpRequest.class, requests.get(0), where);
                        assertEquals(expectedMethod, request.method().name(), where);
                        assertTrue(pipe.channelOutbound().isEmpty(), where);
                        assertTrue(pipe.channelInboundErrors().isEmpty(), where);
                    } else {
                        assertTrue(requests.isEmpty(), where);
                        assertStatus(pipe, status, where);
                    }
                } finally {
                    free(requests);
                    free(drainQueue(pipe.channelOutbound()));
                    pipe.channel().closeNow();
                }
            }
        });
    }

    private void assertStatus(VirtualPipe pipe, int status, String where) throws Exception {
        assertTrue(waitUntil(() -> !pipe.channelOutbound().isEmpty(), 2000), where + ", errors=" + pipe.channelInboundErrors());
        List<ByteBuf> response = drainQueue(pipe.channelOutbound());
        String wire = text(response);
        assertTrue(wire.startsWith("HTTP/1.1 " + status + " "), where + " " + wire);
    }

    private static ProtoInitializer pipeline(boolean routed, int slots) {
        return stack -> {
            ProtoConfig config = new ProtoConfig();
            config.setRcvSlotSize(slots);
            config.setSndSlotSize(slots);
            ProtoInitializer http = branch -> {
                branch.addLast("http", config, new HttpServerDuplex(LIMIT, 8192, 8192));
                branch.addLastDecoder("aggregate", config, new HttpRequestAggregator());
            };
            if (routed) {
                ProtoHelper.standard(config).nextDecoder("probe", new HttpRouteDecoder(LIMIT, 8192)).nextRouteAsStatic("route", new HttpAggregatorRoute(), routing -> routing.branchByInitializer(HttpRouteKey.BRANCH_H1, http)).config(stack);
            } else {
                http.config(stack);
            }
        };
    }
}
