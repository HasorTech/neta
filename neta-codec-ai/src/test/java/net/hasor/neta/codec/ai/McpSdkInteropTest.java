/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.transport.stdio.StdioSoConfig;
import net.hasor.neta.channel.transport.stdio.StdioSocketAddress;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.ai.mcp.McpDecoder;
import net.hasor.neta.codec.ai.mcp.McpDuplex;
import net.hasor.neta.codec.ai.mcp.McpEncoder;
import net.hasor.neta.codec.ai.mcp.McpMessage;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

/** npm install --prefix /tmp/mcp @modelcontextprotocol/sdk@1.32.3 then set NETA_MCP_NODE_MODULES=/tmp/mcp/node_modules. */
@EnabledIfEnvironmentVariable(named = "NETA_MCP_NODE_MODULES", matches = ".+")
class McpSdkInteropTest {
    @Test
    void reversePingDuringToolsList() throws Exception {
        var script = Path.of(getClass().getResource("/mcp-peer.cjs").toURI());
        var config = new StdioSoConfig();
        config.setEnvironment(Map.of("NODE_PATH", System.getenv("NETA_MCP_NODE_MODULES")));
        var inbox = new LinkedBlockingQueue<McpMessage>();
        try (var manager = new NetManager()) {
            var channel = manager.connectSync(new StdioSocketAddress("node", script.toString()), ctx -> {
                ctx.addLast("mcp", new McpDuplex());
                ctx.getChannel().subscribe(PlayLoad::isInbound, p -> inbox.add((McpMessage) p.getData()));
            }, config);
            var client = Map.of("name", "neta", "version", "1");
            var params = Map.of("protocolVersion", "2025-11-25", "clientInfo", client, "capabilities", Map.of());
            var initialize = new McpMessage(Map.of("jsonrpc", "2.0", "id", 1, "method", "initialize", "params", params));
            channel.sendData(initialize).get(5, TimeUnit.SECONDS);
            var init = inbox.poll(10, TimeUnit.SECONDS);
            assertNotNull(init);
            assertEquals("2025-11-25", ((Map<?, ?>) init.getResult()).get("protocolVersion"));
            channel.sendData(new McpMessage(Map.of("jsonrpc", "2.0", "method", "notifications/initialized", "params", Map.of()))).get(5, TimeUnit.SECONDS);
            channel.sendData(new McpMessage(Map.of("jsonrpc", "2.0", "id", 2, "method", "tools/list", "params", Map.of()))).get(5, TimeUnit.SECONDS);
            var ping = inbox.poll(5, TimeUnit.SECONDS);
            assertNotNull(ping);
            assertEquals("ping", ping.getMethod());
            channel.sendData(new McpMessage(Map.of("jsonrpc", "2.0", "id", ping.getId(), "result", Map.of()))).get(5, TimeUnit.SECONDS);
            var result = inbox.poll(5, TimeUnit.SECONDS);
            assertNotNull(result);
            assertEquals(2L, result.getId());
            var tools = (List<?>) ((Map<?, ?>) result.getResult()).get("tools");
            assertEquals("echo", ((Map<?, ?>) tools.get(0)).get("name"));
            channel.close().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void officialClientAnswersPingOnStreamableHttp() throws Exception {
        var script = Path.of(getClass().getResource("/mcp-client.cjs").toURI());
        var exchange = new HttpPeer();
        try (var manager = new NetManager()) {
            var boot = HttpBoot.server().http1().onHttp(ctx -> ctx.addLastDecoder("body", new HttpRequestAggregator(65536)));
            manager.subscribe(PlayLoad::isInbound, p -> {
                if (p.getData() instanceof FullHttpRequest request) {
                    try {
                        exchange.handle((NetChannel) p.getSource(), request);
                    } catch (Throwable failure) {
                        exchange.pong.completeExceptionally(failure);
                    } finally {
                        request.release();
                    }
                }
            });
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), boot.build(), TcpProvider.newConfig());
            var builder = new ProcessBuilder("node", script.toString(), "http://127.0.0.1:" + listener.getListenPort() + "/mcp");
            builder.environment().put("NODE_PATH", System.getenv("NETA_MCP_NODE_MODULES"));
            var process = builder.redirectErrorStream(true).start();
            try {
                assertTrue(process.waitFor(15, TimeUnit.SECONDS));
                if (exchange.pong.isCompletedExceptionally()) {
                    exchange.pong.join();
                }
                assertEquals(0, process.exitValue(), new String(process.getInputStream().readAllBytes(), UTF_8));
                assertEquals("reverse", exchange.pong.get(2, TimeUnit.SECONDS));
            } finally {
                process.destroyForcibly();
            }
        }
    }

    private static class HttpPeer {
        final CompletableFuture<String> pong    = new CompletableFuture<>();
        final McpEncoder                encoder = new McpEncoder(AiFraming.JSON);
        NetChannel events;
        McpMessage call;

        synchronized void handle(NetChannel channel, FullHttpRequest request) {
            var version = request.protocolVersion();
            if (request.method().equals(HttpMethod.GET)) {
                empty(channel, HttpStatus.METHOD_NOT_ALLOWED);
                return;
            }
            var message = new McpDecoder().decode(new String(request.content().asByteArray(), UTF_8));
            if ("initialize".equals(message.getMethod())) {
                var server = Map.of("name", "neta-test", "version", "1");
                var result = Map.of("protocolVersion", "2025-11-25", "capabilities", Map.of("tools", Map.of()), "serverInfo", server);
                var init = new McpMessage(Map.of("jsonrpc", "2.0", "id", message.getId(), "result", result));
                var response = new DefaultFullHttpResponse(version, HttpStatus.OK, encoder.encode(init));
                response.setHeader(HttpHeaderNames.CONTENT_TYPE, "application/json");
                response.setHeader(HttpHeaderNames.CONTENT_LENGTH, String.valueOf(response.content().readableBytes()));
                channel.sendData(response);
            } else if (message.isNotification()) {
                empty(channel, HttpStatus.ACCEPTED);
            } else if ("tools/list".equals(message.getMethod())) {
                this.events = channel;
                this.call = message;
                var headers = new DefaultLastHttpHeaders();
                headers.setHeader(HttpHeaderNames.CONTENT_TYPE, "text/event-stream");
                headers.setHeader(HttpHeaderNames.TRANSFER_ENCODING, "chunked");
                channel.sendData(new Object[] { new DefaultHttpResponse(version, HttpStatus.OK), headers });
                emit(new McpMessage(Map.of("jsonrpc", "2.0", "id", "reverse", "method", "ping", "params", Map.of())));
            } else {
                assertEquals("reverse", message.getId());
                assertNotNull(message.getResult());
                empty(channel, HttpStatus.ACCEPTED);
                var tool = Map.of("name", "echo", "inputSchema", Map.of("type", "object"));
                emit(new McpMessage(Map.of("jsonrpc", "2.0", "id", call.getId(), "result", Map.of("tools", List.of(tool)))));
                events.sendData(new DefaultLastHttpContent(ByteBuf.EMPTY));
                pong.complete((String) message.getId());
            }
        }

        private void emit(McpMessage message) {
            String text = "event: message\ndata: " + encoder.encodeEvent(message).getData() + "\n\n";
            events.sendData(new DefaultHttpContent(ByteBuf.wrap(text.getBytes(UTF_8))));
        }

        private void empty(NetChannel channel, HttpStatus status) {
            var response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, status);
            response.setHeader(HttpHeaderNames.CONTENT_LENGTH, "0");
            channel.sendData(response);
        }
    }
}
