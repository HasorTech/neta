/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai;
import java.io.*;
import java.net.StandardProtocolFamily;
import java.net.UnixDomainSocketAddress;
import java.nio.channels.Channels;
import java.nio.channels.ServerSocketChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.process.*;
import net.hasor.neta.channel.transport.stream.StreamSoConfig;
import net.hasor.neta.channel.transport.stream.StreamSocketAddress;
import net.hasor.neta.channel.transport.unix.UnixSoConfig;
import net.hasor.neta.codec.ai.mcp.McpDuplex;
import net.hasor.neta.codec.ai.mcp.McpMessage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class McpTransportTest {
    private final ExecutorService         workers  = Executors.newFixedThreadPool(3);
    private final BlockingQueue<PlayLoad> incoming = new LinkedBlockingQueue<>();

    @AfterEach
    void shutdown() throws InterruptedException {
        this.workers.shutdownNow();
        assertTrue(this.workers.awaitTermination(5, TimeUnit.SECONDS));
    }

    @Test
    void childStdioKeepsDiagnosticsAndExitOutOfMcpFrames() throws Exception {
        var diagnostics = new ByteArrayOutputStream();
        var exit = new CompletableFuture<ProcessExitMessage>();
        var config = new ProcessSoConfig();
        config.setSoBufSize(7, 11);
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String classes = Path.of(Peer.class.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
        var command = new ProcessSocketAddress(java, "-cp", classes, Peer.class.getName());
        try (var manager = new NetManager()) {
            var channel = manager.connectSync(command, ctx -> {
                ctx.<ProcessMessage, ByteBuf>nextDecoder((context, src, dst) -> {
                    while (src.hasMore() && dst.hasSlot()) {
                        var message = src.takeMessage();
                        if (message instanceof ProcessDataMessage data) {
                            if (data.getType() == ProcessMessageType.STDOUT) {
                                dst.offerMessage(data.content());
                            } else {
                                diagnostics.writeBytes(data.content().asByteArray());
                                data.release();
                            }
                        } else {
                            exit.complete((ProcessExitMessage) message);
                        }
                    }
                    return ProtoStatus.Next;
                });
                ctx.addLast("mcp", new McpDuplex());
            }, config);
            this.exercise(channel);
            assertEquals(0, exit.get(5, TimeUnit.SECONDS).getExitCode());
            channel.close().get(3, TimeUnit.SECONDS);
            assertEquals("diagnostic", diagnostics.toString(StandardCharsets.UTF_8));
        }
    }

    @Test
    void pairedJavaStreamsReassembleFragmentedMcpFrames() throws Exception {
        var config = new StreamSoConfig(this.workers);
        config.setSoBufSize(3, 5);
        try (var manager = new NetManager(); var fromPeer = new PipedInputStream(); var toPeer = new PipedInputStream(); var output = new PipedOutputStream(fromPeer); var input = new PipedOutputStream(toPeer)) {
            var address = new StreamSocketAddress(fromPeer, input);
            var channel = manager.connectSync(address, ctx -> ctx.addLast("mcp", new McpDuplex()), config);
            var peer = this.workers.submit(() -> new Peer().exchange(toPeer, output));
            this.exercise(channel);
            peer.get(5, TimeUnit.SECONDS);
            channel.close().get(3, TimeUnit.SECONDS);
        }
    }

    @Test
    void unixStreamExchangesMcpFramesWithJdkListener(@TempDir Path directory) throws Exception {
        var address = UnixDomainSocketAddress.of(directory.resolve("mcp"));
        try (var manager = new NetManager(); var server = ServerSocketChannel.open(StandardProtocolFamily.UNIX)) {
            server.bind(address);
            var channel = manager.connectSync(address, ctx -> ctx.addLast("mcp", new McpDuplex()), new UnixSoConfig());
            try (var socket = server.accept()) {
                var input = Channels.newInputStream(socket);
                var output = Channels.newOutputStream(socket);
                var peer = this.workers.submit(() -> new Peer().exchange(input, output));
                this.exercise(channel);
                peer.get(5, TimeUnit.SECONDS);
                socket.shutdownOutput();
                channel.close().get(3, TimeUnit.SECONDS);
            }
        }
    }

    private void exercise(NetChannel channel) throws Exception {
        channel.subscribe(this.incoming::add);
        var list = McpMessage.request("list", "tools/list", Map.of());
        var call = McpMessage.request("call", "tools/call", Map.of("name", "echo"));
        var first = channel.sendData(list);
        var second = channel.sendData(call);
        first.get(3, TimeUnit.SECONDS);
        second.get(3, TimeUnit.SECONDS);

        // 正向请求尚未完成，对端复用相同的 ID 发起反向请求。
        var ping = this.next();
        assertEquals("ping", ping.getMethod());
        assertEquals(list.getId(), ping.getId());
        channel.sendData(ping.reply(Map.of())).get(3, TimeUnit.SECONDS);
        var event = this.next();
        assertTrue(event.isNotification());
        assertEquals("notifications/tools/list_changed", event.getMethod());

        // 对端反序返回两个结果，校验请求关联和跨分片的 UTF-8 文本。
        var reply = this.next();
        reply.validateResponseTo(call);
        assertEquals(Map.of("content", List.of(Map.of("type", "text", "text", "你好🌍"))), reply.getResult());
        this.next().validateResponseTo(list);
    }

    private McpMessage next() throws Exception {
        PlayLoad payload = this.incoming.poll(5, TimeUnit.SECONDS);
        assertNotNull(payload);
        assertNull(payload.getError());
        return assertInstanceOf(McpMessage.class, payload.getData());
    }

    /** 只用 JDK 处理对端的逐行报文，子进程不加载 Neta。 */
    public static class Peer {
        public static void main(String[] args) throws IOException {
            System.err.print("diagnostic");
            new Peer().exchange(System.in, System.out);
        }

        Void exchange(InputStream input, OutputStream output) throws IOException {
            var reader = new BufferedReader(new InputStreamReader(input, StandardCharsets.UTF_8));
            this.expect(reader, "\"tools/list\"", "\"list\"");
            this.expect(reader, "\"tools/call\"", "\"call\"");
            output.write("""
                    {"jsonrpc":"2.0","id":"list","method":"ping"}
                    """.getBytes(StandardCharsets.UTF_8));
            output.flush();
            this.expect(reader, "\"result\"", "\"list\"");
            output.write("""
                    {"jsonrpc":"2.0","method":"notifications/tools/list_changed"}
                    {"jsonrpc":"2.0","id":"call","result":{"content":[{"type":"text","text":"你好🌍"}]}}
                    {"jsonrpc":"2.0","id":"list","result":{"tools":[]}}
                    """.getBytes(StandardCharsets.UTF_8));
            output.flush();
            return null;
        }

        private void expect(BufferedReader reader, String field, String id) throws IOException {
            String line = reader.readLine();
            if (line == null || !line.contains(field) || !line.contains(id)) {
                throw new IOException("expected " + field + " and " + id + ", got " + line);
            }
        }
    }
}
